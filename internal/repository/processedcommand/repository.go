package processedcommand

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/lovelykeycap/TripGo/internal/infra/postgres"
)

var errTransactionRequired = errors.New("processed commands require a transaction")

type Repository struct {
	queryTimeout time.Duration
}

func New(queryTimeout time.Duration) *Repository {
	return &Repository{queryTimeout: queryTimeout}
}

func (r *Repository) LockAndCheck(ctx context.Context, commandID uuid.UUID) (bool, error) {
	tx, ok := postgres.TransactionFromContext(ctx)
	if !ok {
		return false, errTransactionRequired
	}
	queryCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	const lock = "SELECT pg_advisory_xact_lock(hashtextextended('tripgo.processed_commands:' || $1::text, 0))"
	if _, err := tx.Exec(queryCtx, lock, commandID.String()); err != nil {
		return false, fmt.Errorf("lock trip command: %w", err)
	}

	const query = "SELECT EXISTS (SELECT 1 FROM processed_commands WHERE command_id = $1)"
	var processed bool
	if err := tx.QueryRow(queryCtx, query, commandID).Scan(&processed); err != nil {
		return false, fmt.Errorf("check processed command: %w", err)
	}
	return processed, nil
}

func (r *Repository) Add(ctx context.Context, commandID, tripID uuid.UUID) error {
	tx, ok := postgres.TransactionFromContext(ctx)
	if !ok {
		return errTransactionRequired
	}
	queryCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	const query = "INSERT INTO processed_commands (command_id, trip_id) VALUES ($1, $2)"
	if _, err := tx.Exec(queryCtx, query, commandID, tripID); err != nil {
		return fmt.Errorf("insert processed command: %w", err)
	}
	return nil
}
