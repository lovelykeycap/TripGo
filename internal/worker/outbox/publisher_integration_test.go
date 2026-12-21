//go:build integration

package outbox

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/mock/gomock"

	"github.com/lovelykeycap/TripGo/internal/infra/postgres"
	"github.com/lovelykeycap/TripGo/internal/infra/retry"
	model "github.com/lovelykeycap/TripGo/internal/model/outbox"
	outboxrepo "github.com/lovelykeycap/TripGo/internal/repository/outbox"
)

func TestIntegrationOutboxReplicasAndRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool := newOutboxPool(ctx, t)
	first, next, other := uuid.New(), uuid.New(), uuid.New()
	const insert = `INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, created_at)
		VALUES ($1, 'trip', $4, 'trip.completed', jsonb_build_object('event_id', $1::uuid), now() - interval '3 seconds'),
		       ($2, 'trip', $4, 'trip.completed', jsonb_build_object('event_id', $2::uuid), now() - interval '2 seconds'),
		       ($3, 'trip', $5, 'trip.completed', jsonb_build_object('event_id', $3::uuid), now() - interval '1 second')`
	if _, err := pool.Exec(ctx, insert, first, next, other, uuid.New(), uuid.New()); err != nil {
		t.Fatal(err)
	}

	sink := NewMockeventPublisher(gomock.NewController(t))
	replica := func(size int) *Publisher {
		t.Helper()
		cfg := Settings{BatchSize: size, PollInterval: time.Second, Retry: retry.Policy{Initial: time.Hour, Max: 2 * time.Hour, Multiplier: 2}}
		p, err := New(outboxrepo.New(pool, 5*time.Second), postgres.NewTxManager(pool, 5*time.Second), sink, cfg,
			slog.New(slog.DiscardHandler), noop.NewMeterProvider().Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	a, b := replica(1), replica(3)
	event := func(id uuid.UUID) gomock.Matcher {
		return gomock.Cond(func(e model.Event) bool { return e.ID == id })
	}
	started, release := make(chan struct{}), make(chan struct{})
	unavailable := errors.New("broker unavailable")
	sink.EXPECT().Publish(gomock.Any(), event(first)).DoAndReturn(func(ctx context.Context, _ model.Event) error {
		close(started)
		select {
		case <-release:
			return unavailable
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	sink.EXPECT().Publish(gomock.Any(), event(other)).Return(nil)
	done := make(chan error, 1)
	go func() { done <- a.poll(ctx) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	err := b.poll(ctx)
	var otherPublished bool
	if err == nil {
		err = pool.QueryRow(ctx, "SELECT published_at IS NOT NULL FROM outbox_events WHERE id = $1", other).Scan(&otherPublished)
	}
	close(release)
	if err := errors.Join(err, <-done); err != nil {
		t.Fatal(err)
	}
	if !otherPublished {
		t.Fatal("second replica did not publish the independent trip while the first was locked")
	}

	const failed = `SELECT attempts, last_error, published_at IS NULL AND next_attempt_at > now() + interval '59 minutes'
		FROM outbox_events WHERE id = $1`
	var attempts int
	var lastError string
	var deferred bool
	if err := pool.QueryRow(ctx, failed, first).Scan(&attempts, &lastError, &deferred); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 || lastError != unavailable.Error() || !deferred {
		t.Fatalf("failed event: attempts=%d, last_error=%q, deferred=%t", attempts, lastError, deferred)
	}
	if err := b.poll(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE outbox_events SET next_attempt_at = now() WHERE id = $1", first); err != nil {
		t.Fatal(err)
	}
	gomock.InOrder(
		sink.EXPECT().Publish(gomock.Any(), event(first)).Return(nil),
		sink.EXPECT().Publish(gomock.Any(), event(next)).Return(nil),
	)
	for range 2 {
		if err := b.poll(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var published int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL").Scan(&published); err != nil {
		t.Fatal(err)
	}
	if published != 3 {
		t.Fatalf("published %d events, want 3", published)
	}
}

func newOutboxPool(ctx context.Context, t *testing.T) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	schema := pgx.Identifier{"outbox_" + uuid.NewString()}.Sanitize()
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	if _, err := pool.Exec(ctx, "CREATE TABLE outbox_events (LIKE public.outbox_events INCLUDING ALL)"); err != nil {
		t.Fatal(err)
	}
	return pool
}
