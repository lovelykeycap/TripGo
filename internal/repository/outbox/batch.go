package outbox

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/lovelykeycap/TripGo/internal/infra/postgres"
	model "github.com/lovelykeycap/TripGo/internal/model/outbox"
)

func (r *Repository) LockBatch(ctx context.Context, limit int) ([]model.Event, error) {
	tx, ok := postgres.TransactionFromContext(ctx)
	if !ok {
		return nil, errTransactionRequired
	}
	queryCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	const query = `SELECT e.id, e.aggregate_id, e.event_type, e.payload, e.attempts
		FROM outbox_events e
		WHERE e.published_at IS NULL AND e.next_attempt_at <= now()
		  AND NOT EXISTS (
			SELECT 1 FROM outbox_events prev
			WHERE prev.aggregate_type = e.aggregate_type AND prev.aggregate_id = e.aggregate_id
			  AND prev.published_at IS NULL AND (prev.created_at, prev.id) < (e.created_at, e.id)
		  )
		ORDER BY e.next_attempt_at, e.created_at, e.id
		LIMIT $1 FOR UPDATE OF e SKIP LOCKED`
	rows, err := tx.Query(queryCtx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("lock pending outbox events: %w", err)
	}
	events, err := pgx.CollectRows(rows, pgx.RowToStructByPos[model.Event])
	if err != nil {
		return nil, fmt.Errorf("read locked outbox events: %w", err)
	}
	return events, nil
}

func (r *Repository) SaveResults(ctx context.Context, results []model.Result) error {
	tx, ok := postgres.TransactionFromContext(ctx)
	if !ok {
		return errTransactionRequired
	}
	queryCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	const published = `UPDATE outbox_events SET published_at = clock_timestamp(), last_error = NULL
		WHERE id = $1 AND published_at IS NULL`
	const failed = `UPDATE outbox_events SET attempts = attempts + 1, last_error = $2,
		next_attempt_at = clock_timestamp() + $3 * interval '1 microsecond'
		WHERE id = $1 AND published_at IS NULL`
	var batch pgx.Batch
	for _, result := range results {
		if result.Err == nil {
			batch.Queue(published, result.ID)
		} else {
			batch.Queue(failed, result.ID, result.Err.Error(), result.Delay.Microseconds())
		}
	}
	if err := tx.SendBatch(queryCtx, &batch).Close(); err != nil {
		return fmt.Errorf("save outbox publication results: %w", err)
	}
	return nil
}
