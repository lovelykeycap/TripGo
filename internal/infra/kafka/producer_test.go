package kafka

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	"github.com/lovelykeycap/TripGo/internal/infra/retry"
	"github.com/lovelykeycap/TripGo/internal/model/outbox"
)

func TestNewProducerAcceptsSubsecondTimeout(t *testing.T) {
	const timeout = 350 * time.Millisecond
	tracer := tracenoop.NewTracerProvider().Tracer("test")
	meter := metricnoop.NewMeterProvider().Meter("test")
	producer, err := NewProducer([]string{"127.0.0.1:1"}, PublishSettings{Timeout: timeout}, tracer, meter)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.client.Close)
	if producer.timeout != timeout {
		t.Fatalf("publish timeout = %s, want %s", producer.timeout, timeout)
	}
}

func TestPublish(t *testing.T) {
	const retried = "retry"
	transient := kerr.LeaderNotAvailable
	for _, tt := range []struct {
		name     string
		replies  []error
		wantErr  error
		counters map[string]int64
	}{
		{"retry succeeds", []error{transient, nil}, nil, map[string]int64{retried: 1, "success": 1}},
		{"permanent failure", []error{kerr.MessageTooLarge}, kerr.MessageTooLarge, nil},
		{"attempts exhausted", []error{transient, transient}, transient, map[string]int64{retried: 1, "exhausted": 1}},
		{"missing ack", []error{transient, context.DeadlineExceeded}, context.DeadlineExceeded, map[string]int64{retried: 1, "exhausted": 1}},
		{"canceled during backoff", []error{transient}, context.Canceled, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := PublishSettings{
					Timeout: time.Second,
					Retry:   retry.Policy{MaxAttempts: 2, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2},
				}
				reader := sdkmetric.NewManualReader()
				meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
				duration, err := meter.Float64Histogram("messaging.publish.duration")
				if err != nil {
					t.Fatal(err)
				}
				start := time.Now()
				finished := start.Add(-time.Minute)
				event, err := outbox.NewTripCompleted(domaintrip.Trip{ID: uuid.New(), FinishedAt: &finished}, start)
				if err != nil {
					t.Fatal(err)
				}
				record := tripEventRecord("events", event)
				client := NewMockproducerClient(gomock.NewController(t))
				for _, reply := range tt.replies {
					if errors.Is(reply, transient) {
						client.EXPECT().ForceMetadataRefresh()
					}
					client.EXPECT().TryProduce(gomock.Any(), gomock.Any(), gomock.Any()).Do(func(ctx context.Context, got *kgo.Record, ack func(*kgo.Record, error)) {
						if deadline, ok := ctx.Deadline(); !ok || !deadline.Equal(start.Add(cfg.Timeout)) {
							t.Fatalf("unexpected deadline %v", deadline)
						}
						if got == record || !reflect.DeepEqual(got, record) {
							t.Fatalf("unexpected Kafka record: %+v", got)
						}
						got.Offset = 42
						got.Headers[0].Key = "changed"
						if !errors.Is(reply, context.DeadlineExceeded) {
							ack(got, reply)
						}
					})
				}
				producer := &Producer{client: client, timeout: cfg.Timeout, tracer: tracenoop.NewTracerProvider().Tracer("test"), duration: duration}
				publisher, err := NewPublisher(cfg, producer.Send, slog.New(slog.DiscardHandler), meter)
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if errors.Is(tt.wantErr, context.Canceled) {
					time.AfterFunc(time.Millisecond, cancel)
				}
				err = publisher.Publish(ctx, record)
				if !errors.Is(err, tt.wantErr) || time.Since(start) > cfg.Timeout {
					t.Fatalf("Publish took %s, error = %v, want %v", time.Since(start), err, tt.wantErr)
				}
				if got := publishCounters(t, reader); !maps.Equal(got, tt.counters) {
					t.Fatalf("counters = %v, want %v", got, tt.counters)
				}
			})
		})
	}
}

func publishCounters(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	counters := make(map[string]int64)
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "tripgo.retry.attempts" {
				continue
			}
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				op, _ := point.Attributes.Value("operation")
				if op.AsString() != "kafka.publish" {
					t.Fatalf("operation = %q", op.AsString())
				}
				outcome, _ := point.Attributes.Value("outcome")
				counters[outcome.AsString()] += point.Value
			}
		}
	}
	return counters
}
