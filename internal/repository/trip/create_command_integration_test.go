//go:build integration

package trip_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/trace/noop"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	"github.com/lovelykeycap/TripGo/internal/infra/postgres"
	"github.com/lovelykeycap/TripGo/internal/repository/processedcommand"
	triprepo "github.com/lovelykeycap/TripGo/internal/repository/trip"
	"github.com/lovelykeycap/TripGo/internal/repository/triphistory"
	"github.com/lovelykeycap/TripGo/internal/usecase/trip/create"
)

type commandMetrics struct {
	created atomic.Int32
}

func (m *commandMetrics) RecordCreated(context.Context) {
	m.created.Add(1)
}

type failingCommandRepository struct {
	*processedcommand.Repository
	err error
}

func (r failingCommandRepository) Add(ctx context.Context, commandID, tripID uuid.UUID) error {
	if err := r.Repository.Add(ctx, commandID, tripID); err != nil {
		return err
	}
	return r.err
}

func TestIntegrationConcurrentCreateCommand(t *testing.T) {
	pool := newPool(t)
	input := newCreateCommandInput(t, pool)
	commands := processedcommand.New(queryTimeout)
	metrics := &commandMetrics{}
	uc := create.New(triprepo.New(pool, queryTimeout), triphistory.New(pool, queryTimeout), commands,
		postgres.NewTxManager(pool, queryTimeout), noop.NewTracerProvider().Tracer("test"), slog.New(slog.NewJSONHandler(io.Discard, nil)), metrics)
	commandID := uuid.New()
	start := make(chan struct{})
	type result struct {
		created bool
		err     error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			created, err := uc.CreateFromCommand(t.Context(), commandID, input)
			results <- result{created: created, err: err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	if err := errors.Join(first.err, second.err); err != nil {
		t.Fatalf("concurrent delivery failed: %v", err)
	}
	if first.created == second.created {
		t.Fatalf("concurrent deliveries created = %t, %t; want one creation", first.created, second.created)
	}
	if created, err := uc.CreateFromCommand(t.Context(), commandID, input); created || err != nil {
		t.Fatalf("repeated delivery = %t, %v; want duplicate", created, err)
	}
	if created, err := uc.CreateFromCommand(t.Context(), uuid.New(), input); created || !errors.Is(err, domaintrip.ErrDriverBusy) {
		t.Fatalf("new command for busy driver = %t, %v; want ErrDriverBusy", created, err)
	}
	assertCreateCommandRows(t, pool, input.UserID, commandID, 1)
	if got := metrics.created.Load(); got != 1 {
		t.Errorf("recorded creations = %d, want 1", got)
	}
}

func TestIntegrationCreateCommandRollback(t *testing.T) {
	pool := newPool(t)
	input := newCreateCommandInput(t, pool)
	trips := triprepo.New(pool, queryTimeout)
	history := triphistory.New(pool, queryTimeout)
	commands := processedcommand.New(queryTimeout)
	tx := postgres.NewTxManager(pool, queryTimeout)
	tracer := noop.NewTracerProvider().Tracer("test")
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	metrics := &commandMetrics{}
	commandID := uuid.New()
	insertErr := errors.New("failed after inserting processed command")
	failing := create.New(trips, history, failingCommandRepository{Repository: commands, err: insertErr}, tx, tracer, logger, metrics)
	if created, err := failing.CreateFromCommand(t.Context(), commandID, input); created || !errors.Is(err, insertErr) {
		t.Fatalf("failed delivery = %t, %v; want insert error", created, err)
	}
	assertCreateCommandRows(t, pool, input.UserID, commandID, 0)
	if got := metrics.created.Load(); got != 0 {
		t.Errorf("recorded creations after rollback = %d, want 0", got)
	}

	uc := create.New(trips, history, commands, tx, tracer, logger, metrics)
	if created, err := uc.CreateFromCommand(t.Context(), commandID, input); !created || err != nil {
		t.Fatalf("delivery after rollback = %t, %v; want creation", created, err)
	}
	assertCreateCommandRows(t, pool, input.UserID, commandID, 1)
}

func newCreateCommandInput(t *testing.T, pool *pgxpool.Pool) create.Input {
	t.Helper()
	input := create.Input{UserID: uuid.New(), DriverID: uuid.New(), Price: 500}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)
		defer cancel()
		if _, err := pool.Exec(ctx, "DELETE FROM trips WHERE user_id = $1", input.UserID); err != nil {
			t.Errorf("delete test trips: %v", err)
		}
	})
	return input
}

func assertCreateCommandRows(t *testing.T, pool *pgxpool.Pool, userID, commandID uuid.UUID, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), queryTimeout)
	defer cancel()
	const query = `SELECT
		(SELECT COUNT(*) FROM trips WHERE user_id = $1),
		(SELECT COUNT(*) FROM trip_status_history h JOIN trips t ON t.id = h.trip_id WHERE t.user_id = $1),
		(SELECT COUNT(*) FROM processed_commands c JOIN trips t ON t.id = c.trip_id WHERE t.user_id = $1 AND c.command_id = $2)`
	var trips, history, commands int
	if err := pool.QueryRow(ctx, query, userID, commandID).Scan(&trips, &history, &commands); err != nil {
		t.Fatal(err)
	}
	if trips != want || history != want || commands != want {
		t.Errorf("trips=%d, history=%d, processed commands=%d; want %d each", trips, history, commands, want)
	}
}
