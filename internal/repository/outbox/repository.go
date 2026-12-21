package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	"github.com/lovelykeycap/TripGo/internal/infra/postgres"
	model "github.com/lovelykeycap/TripGo/internal/model/outbox"
)

var errTransactionRequired = errors.New("outbox writes and locks require a transaction")

type Repository struct {
	pool         *pgxpool.Pool
	queryTimeout time.Duration
}

func New(pool *pgxpool.Pool, queryTimeout time.Duration) *Repository {
	return &Repository{pool: pool, queryTimeout: queryTimeout}
}

func (r *Repository) AddTripCompleted(ctx context.Context, trip domaintrip.Trip) error {
	tx, ok := postgres.TransactionFromContext(ctx)
	if !ok {
		return errTransactionRequired
	}
	event, err := model.NewTripCompleted(trip, time.Now())
	if err != nil {
		return err
	}
	queryCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	const query = `INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload)
		VALUES ($1, 'trip', $2, $3, $4)`
	if _, err := tx.Exec(queryCtx, query, event.ID, event.AggregateID, event.EventType, event.Payload); err != nil {
		return fmt.Errorf("insert trip event into outbox: %w", err)
	}
	return nil
}

func (r *Repository) Pending(ctx context.Context) (int64, float64, error) {
	queryCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	const query = `SELECT count(*), GREATEST(0, date_part('epoch', statement_timestamp() - min(created_at)))
		FROM outbox_events WHERE published_at IS NULL`
	var count int64
	var age float64
	if err := r.pool.QueryRow(queryCtx, query).Scan(&count, &age); err != nil {
		return 0, 0, fmt.Errorf("read pending outbox events: %w", err)
	}
	return count, age, nil
}
