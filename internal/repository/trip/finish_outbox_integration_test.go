//go:build integration

package trip_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	"github.com/lovelykeycap/TripGo/internal/infra/positionstream"
	"github.com/lovelykeycap/TripGo/internal/infra/postgres"
	"github.com/lovelykeycap/TripGo/internal/infra/telemetry/tripmetrics"
	outboxrepo "github.com/lovelykeycap/TripGo/internal/repository/outbox"
	triprepo "github.com/lovelykeycap/TripGo/internal/repository/trip"
	"github.com/lovelykeycap/TripGo/internal/repository/triphistory"
	"github.com/lovelykeycap/TripGo/internal/usecase/trip/finish"
)

func TestIntegrationFinishOutbox(t *testing.T) {
	pool := newPool(t)
	trips := triprepo.New(pool, queryTimeout)
	history := triphistory.New(pool, queryTimeout)
	outbox := outboxrepo.New(pool, queryTimeout)
	manager := postgres.NewTxManager(pool, queryTimeout)
	logger := slog.New(slog.DiscardHandler)
	metrics, err := tripmetrics.New(metricnoop.NewMeterProvider().Meter("test"), trips, logger)
	if err != nil {
		t.Fatal(err)
	}
	tracer := tracenoop.NewTracerProvider().Tracer("test")
	newFinish := func() *finish.Usecase {
		return finish.New(trips, history, manager, tracer, logger, metrics, outbox, positionstream.New(1))
	}
	trip := newTrip(t, pool)
	if err := trips.Create(t.Context(), trip); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)
		defer cancel()
		if _, err := pool.Exec(ctx, "DELETE FROM outbox_events WHERE aggregate_id = $1", trip.ID); err != nil {
			t.Errorf("delete test events: %v", err)
		}
	})
	assertState := func(status domaintrip.Status, count int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), queryTimeout)
		defer cancel()
		const query = `SELECT status,
			(SELECT count(*) FROM trip_status_history WHERE trip_id = $1),
			(SELECT count(*) FROM outbox_events WHERE aggregate_id = $1)
			FROM trips WHERE id = $1`
		var got domaintrip.Status
		var changes, events int
		if err := pool.QueryRow(ctx, query, trip.ID).Scan(&got, &changes, &events); err != nil {
			t.Fatal(err)
		}
		if got != status || changes != count || events != count {
			t.Fatalf("trip status=%s, history=%d, events=%d; want %s, %d, %d", got, changes, events, status, count, count)
		}
	}

	err = manager.Do(t.Context(), func(ctx context.Context) error {
		tx, ok := postgres.TransactionFromContext(ctx)
		if !ok {
			return errors.New("missing transaction")
		}
		const query = `CREATE TEMP TABLE outbox_events (
			LIKE public.outbox_events INCLUDING ALL, CONSTRAINT reject_event CHECK (false)
		) ON COMMIT DROP`
		if _, err := tx.Exec(ctx, query); err != nil {
			return err
		}
		_, err := newFinish().Finish(ctx, trip.ID)
		return err
	})
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.ConstraintName != "reject_event" {
		t.Fatalf("Finish() error = %v, want outbox constraint violation", err)
	}
	assertState(domaintrip.StatusActive, 0)

	start := make(chan struct{})
	results := make(chan error, 2)
	for range 2 {
		uc := newFinish()
		go func() {
			<-start
			_, err := uc.Finish(t.Context(), trip.ID)
			results <- err
		}()
	}
	close(start)
	first, second := <-results, <-results
	if first != nil {
		first, second = second, first
	}
	if first != nil || !errors.Is(second, domaintrip.ErrTripCompleted) {
		t.Fatalf("concurrent Finish() errors = %v, %v; want one success and one ErrTripCompleted", first, second)
	}
	assertState(domaintrip.StatusCompleted, 1)
}
