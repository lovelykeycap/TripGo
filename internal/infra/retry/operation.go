package retry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type Operation struct {
	name     string
	policy   Policy
	logger   *slog.Logger
	attempts metric.Int64Counter
}

func NewOperation(name string, policy Policy, logger *slog.Logger, meter metric.Meter) (*Operation, error) {
	attempts, err := meter.Int64Counter("tripgo.retry.attempts", metric.WithUnit("{attempt}"))
	if err != nil {
		return nil, fmt.Errorf("create retry attempts counter: %w", err)
	}
	return &Operation{name: name, policy: policy, logger: logger, attempts: attempts}, nil
}

func (o *Operation) Do(ctx context.Context, allow func(context.Context) error, call func(context.Context) (Decision, error)) error {
	var attempt int
	var lastErr error
	var decision Decision
	err := o.policy.Do(ctx, func(ctx context.Context) (Decision, error) {
		if allow != nil {
			if err := allow(ctx); err != nil {
				decision = Decision{}
				return decision, err
			}
		}
		attempt++
		if attempt > 1 {
			o.record(ctx, "retry")
			o.logger.WarnContext(ctx, "retrying outgoing call", "operation", o.name, "attempt", attempt, "error", lastErr)
		}
		decision, lastErr = call(ctx)
		return decision, lastErr
	})
	switch {
	case err == nil:
		o.record(ctx, "success")
	case decision.Retry && !errors.Is(err, context.Canceled):
		o.record(ctx, "exhausted")
	}
	return err
}

func (o *Operation) record(ctx context.Context, outcome string) {
	o.attempts.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", o.name), attribute.String("outcome", outcome)))
}
