package outbox

//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=outbox

import (
	"context"

	model "github.com/lovelykeycap/TripGo/internal/model/outbox"
)

type repository interface {
	LockBatch(ctx context.Context, limit int) ([]model.Event, error)
	SaveResults(ctx context.Context, results []model.Result) error
	Pending(ctx context.Context) (int64, float64, error)
}

type txManager interface {
	Do(ctx context.Context, fn func(context.Context) error) error
}

type eventPublisher interface {
	Publish(ctx context.Context, event model.Event) error
}
