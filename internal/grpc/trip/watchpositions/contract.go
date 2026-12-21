package watchpositions

//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=watchpositions_test

import (
	"context"

	"github.com/google/uuid"

	"github.com/lovelykeycap/TripGo/internal/usecase/trip/positions/watch"
)

type positionSubscriber interface {
	Subscribe(ctx context.Context, tripID uuid.UUID) (watch.Subscription, error)
}
