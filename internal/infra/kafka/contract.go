package kafka

//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

type producerClient interface {
	TryProduce(ctx context.Context, record *kgo.Record, promise func(*kgo.Record, error))
	ForceMetadataRefresh()
	Close()
}
