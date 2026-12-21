package watch

//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=watch_test

import (
	"context"

	"github.com/google/uuid"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
)

type Subscription struct {
	Positions <-chan domaintrip.Position
	Context   context.Context
	Close     func()
}

type tripRepository interface {
	Get(ctx context.Context, id uuid.UUID) (domaintrip.Trip, error)
}

type positionSubscriber interface {
	Subscribe(ctx context.Context, tripID uuid.UUID) (Subscription, error)
}
