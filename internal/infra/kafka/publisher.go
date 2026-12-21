package kafka

import (
	"context"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric"

	"github.com/lovelykeycap/TripGo/internal/infra/retry"
)

type PublishSettings struct {
	Timeout time.Duration
	Retry   retry.Policy
}

type SendFunc func(context.Context, *kgo.Record) error

type Publisher struct {
	timeout  time.Duration
	send     SendFunc
	attempts *retry.Operation
}

func NewPublisher(cfg PublishSettings, send SendFunc, logger *slog.Logger, meter metric.Meter) (*Publisher, error) {
	attempts, err := retry.NewOperation("kafka.publish", cfg.Retry, logger, meter)
	if err != nil {
		return nil, err
	}
	return &Publisher{timeout: cfg.Timeout, send: send, attempts: attempts}, nil
}

func (p *Publisher) Publish(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	return p.attempts.Do(ctx, nil, func(ctx context.Context) (retry.Decision, error) {
		err := p.send(ctx, record)
		return BrokerRetry(err), err
	})
}
