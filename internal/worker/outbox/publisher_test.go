package outbox

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/lovelykeycap/TripGo/internal/infra/retry"
	model "github.com/lovelykeycap/TripGo/internal/model/outbox"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func newTestPublisher(t *testing.T, meter metric.Meter) (*Publisher, *Mockrepository, *MockeventPublisher) {
	t.Helper()
	ctrl := gomock.NewController(t)
	repo := NewMockrepository(ctrl)
	events := NewMockeventPublisher(ctrl)
	manager := NewMocktxManager(ctrl)
	manager.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		return fn(ctx)
	})
	cfg := Settings{
		BatchSize: 2, PollInterval: time.Second,
		Retry: retry.Policy{Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2},
	}
	p, err := New(repo, manager, events, cfg, slog.New(slog.DiscardHandler), meter)
	if err != nil {
		t.Fatal(err)
	}
	return p, repo, events
}

func TestPublisherBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := sdkmetric.NewManualReader()
		meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
		p, repo, events := newTestPublisher(t, meter)
		first, second := model.Event{ID: uuid.New()}, model.Event{ID: uuid.New(), Attempts: 2}
		unavailable := errors.New("broker unavailable")
		repo.EXPECT().LockBatch(gomock.Any(), 2).Return([]model.Event{first, second}, nil)
		events.EXPECT().Publish(gomock.Any(), first).Return(nil)
		events.EXPECT().Publish(gomock.Any(), second).Return(unavailable)
		repo.EXPECT().SaveResults(gomock.Any(), []model.Result{
			{ID: first.ID}, {ID: second.ID, Err: unavailable, Delay: 400 * time.Millisecond},
		}).Return(nil)
		repo.EXPECT().Pending(gomock.Any()).Return(int64(1), 2.5, nil)

		stop := p.Start(t.Context())
		<-time.After(time.Second)
		synctest.Wait()
		if err := stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		var data metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &data); err != nil {
			t.Fatal(err)
		}
		got := make(map[string]float64)
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				switch m.Name {
				case "tripgo.outbox.pending":
					got["pending"] = float64(m.Data.(metricdata.Gauge[int64]).DataPoints[0].Value)
				case "tripgo.outbox.age":
					got["age"] = m.Data.(metricdata.Histogram[float64]).DataPoints[0].Sum
				case "tripgo.outbox.published":
					for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
						result, _ := point.Attributes.Value("result")
						got[result.AsString()] = float64(point.Value)
					}
				}
			}
		}
		want := map[string]float64{"ok": 1, "error": 1, "pending": 1, "age": 2.5}
		if !maps.Equal(got, want) {
			t.Fatalf("outbox metrics = %v, want %v", got, want)
		}
	})
}

func TestPublisherShutdownDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, repo, events := newTestPublisher(t, noop.NewMeterProvider().Meter("test"))
		event := model.Event{ID: uuid.New()}
		repo.EXPECT().LockBatch(gomock.Any(), 2).Return([]model.Event{event}, nil)
		started := make(chan struct{})
		events.EXPECT().Publish(gomock.Any(), event).DoAndReturn(func(ctx context.Context, _ model.Event) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		})
		stop := p.Start(t.Context())
		<-started
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		if err := stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("stop error = %v, want deadline exceeded", err)
		}
	})
}
