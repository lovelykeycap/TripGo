package push

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lovelykeycap/TripGo/internal/infra/ratelimit"
	"github.com/lovelykeycap/TripGo/internal/infra/retry"
)

func TestCircuitBreaker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := Settings{
			Addr: "passthrough:///push", Timeout: time.Second,
			Retry:   retry.Policy{MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2},
			Breaker: BreakerSettings{FailureThreshold: 2, OpenTimeout: 2 * time.Second, SuccessThreshold: 2},
		}
		gateway, reader := newTestGateway(t, cfg, 3, slog.New(slog.DiscardHandler))
		client := NewMockPushServiceClient(gomock.NewController(t))
		gateway.client = client
		unavailable := status.Error(codes.Unavailable, "unavailable")
		gomock.InOrder(
			client.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, unavailable).Times(2),
			client.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).Times(3),
		)
		check := func(want error, elapsed time.Duration) {
			t.Helper()
			start := time.Now()
			err := gateway.RequestPosition(t.Context(), uuid.New(), uuid.New())
			if !errors.Is(err, want) || time.Since(start) != elapsed {
				t.Fatalf("RequestPosition = %v in %s, want %v in %s", err, time.Since(start), want, elapsed)
			}
		}
		check(unavailable, cfg.Retry.Initial)
		time.Sleep(cfg.Breaker.OpenTimeout - time.Nanosecond)
		check(ErrCircuitOpen, 0)
		time.Sleep(time.Nanosecond)
		check(nil, 0)
		check(nil, 0)
		check(nil, 0)
		want := map[string]int64{
			"allowed": 5, "retry": 1, "success": 3,
			"closed->open": 1, "open->half-open": 1, "half-open->closed": 1,
		}
		if got := pushCounters(t, reader); !maps.Equal(got, want) {
			t.Fatalf("counters = %v, want %v", got, want)
		}
	})
}

func TestFailedProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := BreakerSettings{FailureThreshold: 1, OpenTimeout: time.Second, SuccessThreshold: 2}
		b, err := newBreaker(cfg, noop.NewMeterProvider().Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		ctx := t.Context()
		limit := ratelimit.New(1, 3)
		acquire := func(want error) uint64 {
			t.Helper()
			gen, err := b.acquire(ctx, limit.Allow)
			if !errors.Is(err, want) {
				t.Fatalf("acquire = %v, want %v", err, want)
			}
			return gen
		}
		b.record(ctx, acquire(nil), status.Error(codes.InvalidArgument, "invalid"))
		b.record(ctx, acquire(nil), context.Canceled)
		b.record(ctx, acquire(nil), context.DeadlineExceeded)
		time.Sleep(cfg.OpenTimeout)
		gen := acquire(nil)
		acquire(ratelimit.ErrThrottled)
		time.Sleep(time.Second)
		other := acquire(nil)
		acquire(ErrCircuitOpen)
		b.record(ctx, gen, status.Error(codes.Unavailable, "unavailable"))
		time.Sleep(cfg.OpenTimeout - time.Nanosecond)
		acquire(ErrCircuitOpen)
		time.Sleep(time.Nanosecond)
		gen = acquire(nil)
		b.record(ctx, other, nil)
		if state := b.record(ctx, gen, nil); state != halfOpen {
			t.Fatalf("late success affected new probes, state = %s", state)
		}
		time.Sleep(time.Second)
		if state := b.record(ctx, acquire(nil), nil); state != closed {
			t.Fatalf("state = %s, want closed", state)
		}
	})
}

func TestConcurrentProbes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := BreakerSettings{FailureThreshold: 1, OpenTimeout: time.Second, SuccessThreshold: 2}
		b, err := newBreaker(cfg, noop.NewMeterProvider().Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		ctx := t.Context()
		limit := ratelimit.New(100, 100)
		gen, err := b.acquire(ctx, limit.Allow)
		if err != nil {
			t.Fatal(err)
		}
		b.record(ctx, gen, context.DeadlineExceeded)
		time.Sleep(cfg.OpenTimeout)

		var workers sync.WaitGroup
		probes := make(chan uint64, 16)
		for range cap(probes) {
			workers.Go(func() {
				gen, err := b.acquire(ctx, limit.Allow)
				if err == nil {
					probes <- gen
				} else if !errors.Is(err, ErrCircuitOpen) {
					t.Error(err)
				}
			})
		}
		workers.Wait()
		if len(probes) != int(cfg.SuccessThreshold) {
			t.Fatalf("admitted %d probes, want %d", len(probes), cfg.SuccessThreshold)
		}
		b.record(ctx, <-probes, nil)
		if _, err := b.acquire(ctx, limit.Allow); !errors.Is(err, ErrCircuitOpen) {
			t.Fatalf("extra probe = %v, want ErrCircuitOpen", err)
		}
		b.record(ctx, <-probes, nil)
	})
}
