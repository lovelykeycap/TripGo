package create

//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=create_test

import (
	"context"

	"github.com/google/uuid"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
)

type tripRepository interface {
	Create(ctx context.Context, newTrip domaintrip.Trip) error
}

type tripHistoryRepository interface {
	Add(ctx context.Context, change domaintrip.StatusChange) error
}

type processedCommandRepository interface {
	LockAndCheck(ctx context.Context, commandID uuid.UUID) (bool, error)
	Add(ctx context.Context, commandID, tripID uuid.UUID) error
}

type txManager interface {
	Do(ctx context.Context, fn func(context.Context) error) error
}

type tripMetrics interface {
	RecordCreated(ctx context.Context)
}
