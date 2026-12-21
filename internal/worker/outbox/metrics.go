package outbox

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type metrics struct {
	pending   metric.Int64Gauge
	published metric.Int64Counter
	age       metric.Float64Histogram
}

func newMetrics(meter metric.Meter) (*metrics, error) {
	pending, err := meter.Int64Gauge("tripgo.outbox.pending", metric.WithUnit("{event}"))
	if err != nil {
		return nil, fmt.Errorf("create pending outbox gauge: %w", err)
	}
	published, err := meter.Int64Counter("tripgo.outbox.published", metric.WithUnit("{event}"))
	if err != nil {
		return nil, fmt.Errorf("create published outbox counter: %w", err)
	}
	age, err := meter.Float64Histogram("tripgo.outbox.age", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create outbox age histogram: %w", err)
	}
	return &metrics{pending: pending, published: published, age: age}, nil
}

func (p *Publisher) recordPending(ctx context.Context) {
	count, age, err := p.repo.Pending(ctx)
	if err != nil {
		if ctx.Err() == nil {
			p.logger.WarnContext(ctx, "failed to collect outbox metrics", "error", err)
		}
		return
	}
	p.metrics.pending.Record(ctx, count)
	if count > 0 {
		p.metrics.age.Record(ctx, age)
	}
}

func (m *metrics) recordResult(ctx context.Context, err error) {
	result := "ok"
	if err != nil {
		result = "error"
	}
	m.published.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}
