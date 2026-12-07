package tripcommands

//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=tripcommands

import (
	"context"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/lovelykeycap/TripGo/internal/usecase/trip/create"
)

type tripCreator interface {
	CreateFromCommand(ctx context.Context, commandID uuid.UUID, input create.Input) (created bool, err error)
}

type publisher interface {
	Publish(ctx context.Context, record *kgo.Record) error
}
