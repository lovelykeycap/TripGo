package push

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var ErrCircuitOpen = errors.New("push circuit breaker is open")

type BreakerSettings struct {
	FailureThreshold int32
	OpenTimeout      time.Duration
	SuccessThreshold int32
}

type breakerState string

const (
	closed   breakerState = "closed"
	open     breakerState = "open"
	halfOpen breakerState = "half-open"
)

type breaker struct {
	mu          sync.Mutex
	cfg         BreakerSettings
	state       breakerState
	generation  uint64
	probeAt     time.Time
	failures    int32
	successes   int32
	inFlight    int32
	transitions metric.Int64Counter
}

func newBreaker(cfg BreakerSettings, meter metric.Meter) (*breaker, error) {
	transitions, err := meter.Int64Counter("tripgo.circuit_breaker.transitions", metric.WithUnit("{transition}"))
	if err != nil {
		return nil, fmt.Errorf("create circuit breaker transitions counter: %w", err)
	}
	return &breaker{cfg: cfg, state: closed, transitions: transitions}, nil
}

func (b *breaker) acquire(ctx context.Context, checkLimit func(context.Context) error) (uint64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == open {
		if time.Now().Before(b.probeAt) {
			return 0, ErrCircuitOpen
		}
		b.transition(ctx, halfOpen)
	}
	if b.state == halfOpen && b.successes+b.inFlight >= b.cfg.SuccessThreshold {
		return 0, ErrCircuitOpen
	}
	if err := checkLimit(ctx); err != nil {
		return 0, err
	}
	if b.state == halfOpen {
		b.inFlight++
	}
	return b.generation, nil
}

func (b *breaker) record(ctx context.Context, generation uint64, err error) breakerState {
	b.mu.Lock()
	defer b.mu.Unlock()

	if generation != b.generation {
		return b.state
	}
	if b.state == halfOpen {
		b.inFlight--
	}
	switch {
	case err == nil:
		b.failures = 0
		if b.state == halfOpen {
			b.successes++
			if b.successes >= b.cfg.SuccessThreshold {
				b.transition(ctx, closed)
			}
		}
	case transientFailure(err):
		b.failures++
		if b.state == halfOpen || b.failures >= b.cfg.FailureThreshold {
			b.transition(ctx, open)
		}
	}
	return b.state
}

func (b *breaker) transition(ctx context.Context, next breakerState) {
	b.transitions.Add(ctx, 1, metric.WithAttributes(
		attribute.String("operation", operation),
		attribute.String("from", string(b.state)),
		attribute.String("to", string(next)),
	))
	b.state = next
	b.generation++
	b.failures, b.successes, b.inFlight = 0, 0, 0
	if next == open {
		b.probeAt = time.Now().Add(b.cfg.OpenTimeout)
	}
}
