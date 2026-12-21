package tripcommands

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/lovelykeycap/TripGo/internal/infra/kafka"
	"github.com/lovelykeycap/TripGo/internal/infra/retry"
)

type brokerStep struct {
	name     string
	timeout  time.Duration
	attempts *retry.Operation
}

func newBrokerStep(name string, timeout time.Duration, policy retry.Policy, logger *slog.Logger, meter metric.Meter) (brokerStep, error) {
	attempts, err := retry.NewOperation(name, policy, logger, meter)
	if err != nil {
		return brokerStep{}, err
	}
	return brokerStep{name: name, timeout: timeout, attempts: attempts}, nil
}

func (c *Consumer) runBrokerStep(ctx, active context.Context, step brokerStep, call func(context.Context) error) error {
	if !c.takeSlot(ctx, nil) {
		return ctx.Err()
	}
	budget, cancel := context.WithTimeout(ctx, step.timeout)
	defer cancel()
	retries, stopRetries := context.WithCancel(budget)
	defer stopRetries()

	reserved := true
	allow := func(ctx context.Context) error {
		if reserved || c.takeSlot(ctx, active.Done()) {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return context.Canceled
	}
	var detach func() bool
	err := step.attempts.Do(retries, allow, func(context.Context) (retry.Decision, error) {
		if reserved {
			reserved = false
			detach = context.AfterFunc(active, stopRetries)
		}
		defer func() { <-c.slots }()
		err := call(budget)
		return kafka.BrokerRetry(err), err
	})
	if reserved {
		<-c.slots
	} else {
		detach()
	}
	if err != nil {
		return fmt.Errorf("%s: %w", step.name, err)
	}
	return nil
}
