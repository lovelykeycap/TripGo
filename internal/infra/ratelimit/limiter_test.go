package ratelimit_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"

	"github.com/lovelykeycap/TripGo/internal/infra/ratelimit"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestBurstAndRefill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const burst = 3
		limiter := ratelimit.New(10, burst)
		check := func(want error) {
			t.Helper()
			if err := limiter.Allow(t.Context()); !errors.Is(err, want) {
				t.Fatalf("Allow() = %v, want %v", err, want)
			}
		}

		for range burst {
			check(nil)
		}
		check(ratelimit.ErrThrottled)

		start := time.Now()
		for range 10 {
			<-time.After(99 * time.Millisecond)
			check(ratelimit.ErrThrottled)
			<-time.After(time.Millisecond)
			check(nil)
		}
		if elapsed := time.Since(start); elapsed != time.Second {
			t.Fatalf("10 refills took %s, want 1s", elapsed)
		}

		<-time.After(time.Hour)
		for range burst {
			check(nil)
		}
		check(ratelimit.ErrThrottled)
	})
}

func TestCancelledCallsKeepToken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter := ratelimit.New(10, 1)
		cancelled, cancel := context.WithCancel(t.Context())
		cancel()
		expired, stop := context.WithTimeout(t.Context(), 0)
		defer stop()
		for _, ctx := range []context.Context{cancelled, expired} {
			if err := limiter.Allow(ctx); !errors.Is(err, ctx.Err()) {
				t.Fatalf("Allow() = %v, want %v", err, ctx.Err())
			}
		}
		if err := limiter.Allow(t.Context()); err != nil {
			t.Fatalf("token lost: %v", err)
		}
	})
}

func TestConcurrentCallsShareBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const burst = 10
		limiter := ratelimit.New(10, burst)
		var allowed atomic.Int32
		var workers sync.WaitGroup
		for range 100 {
			workers.Go(func() {
				err := limiter.Allow(t.Context())
				if err == nil {
					allowed.Add(1)
				} else if !errors.Is(err, ratelimit.ErrThrottled) {
					t.Errorf("Allow() = %v", err)
				}
			})
		}
		workers.Wait()
		if got := allowed.Load(); got != burst {
			t.Fatalf("allowed %d calls, want %d", got, burst)
		}
	})
}
