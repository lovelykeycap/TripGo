package retry

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestBackoff(t *testing.T) {
	p := Policy{Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2, Jitter: 0.2}
	for _, tt := range []struct {
		attempt int
		sample  float64
		want    time.Duration
	}{
		{0, 0, 80 * time.Millisecond},
		{0, 1, 120 * time.Millisecond},
		{2, 0.5, 400 * time.Millisecond},
		{4, 1, time.Second},
		{10000, 0, 800 * time.Millisecond},
	} {
		if got := p.delay(tt.attempt, tt.sample); got != tt.want {
			t.Errorf("delay(%d, %f) = %s, want %s", tt.attempt, tt.sample, got, tt.want)
		}
	}
}

func TestDoLimitsAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := Policy{MaxAttempts: 5, Initial: 100 * time.Millisecond, Max: 300 * time.Millisecond, Multiplier: 2}
		failure := errors.New("unavailable")
		start := time.Now()
		var calls []time.Duration
		err := p.Do(t.Context(), func(context.Context) (Decision, error) {
			calls = append(calls, time.Since(start))
			return Decision{Retry: true}, failure
		})
		want := []time.Duration{0, 100 * time.Millisecond, 300 * time.Millisecond, 600 * time.Millisecond, 900 * time.Millisecond}
		if !errors.Is(err, failure) || !slices.Equal(calls, want) || time.Since(start) != want[len(want)-1] {
			t.Fatalf("calls = %v, elapsed = %s, error = %v", calls, time.Since(start), err)
		}
	})
}

func TestDoHTTP(t *testing.T) {
	for _, tt := range []struct {
		code  int
		after string
		calls int
		wait  time.Duration
	}{
		{400, "", 1, 0},
		{404, "2", 1, 0},
		{429, "2", 2, 2 * time.Second},
		{429, "3", 1, 0},
		{429, "0", 2, 0},
		{429, "bad", 2, time.Millisecond},
		{503, "", 2, time.Millisecond},
	} {
		synctest.Test(t, func(t *testing.T) {
			p := Policy{MaxAttempts: 3, Initial: time.Millisecond, Max: time.Second, Multiplier: 2}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			start := time.Now()
			calls := 0
			response := &http.Response{StatusCode: tt.code, Header: http.Header{"Retry-After": {tt.after}}}
			err := p.Do(ctx, func(context.Context) (Decision, error) {
				calls++
				if calls == 1 {
					return HTTP(response), errors.New(http.StatusText(tt.code))
				}
				return Decision{}, nil
			})
			if calls != tt.calls || time.Since(start) != tt.wait || (err != nil) != (tt.calls == 1) {
				t.Fatalf("HTTP %d Retry-After %q: calls = %d, elapsed = %s, error = %v", tt.code, tt.after, calls, time.Since(start), err)
			}
		})
	}
}

func TestDoCancellationDuringBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := Policy{MaxAttempts: 3, Initial: time.Second, Max: time.Second, Multiplier: 2}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		time.AfterFunc(time.Millisecond, cancel)
		calls := 0
		err := p.Do(ctx, func(context.Context) (Decision, error) {
			calls++
			return Decision{Retry: true}, context.DeadlineExceeded
		})
		if !errors.Is(err, context.Canceled) || calls != 1 || time.Since(start) != time.Millisecond {
			t.Fatalf("calls = %d, elapsed = %s, error = %v", calls, time.Since(start), err)
		}
	})
}

func TestDoSharesDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := Policy{MaxAttempts: 3, Initial: time.Second, Max: time.Second, Multiplier: 2}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		start := time.Now()
		calls := 0
		err := p.Do(ctx, func(ctx context.Context) (Decision, error) {
			calls++
			if calls == 1 {
				return Decision{Retry: true}, context.DeadlineExceeded
			}
			<-ctx.Done()
			return Decision{Retry: true}, ctx.Err()
		})
		if !errors.Is(err, context.DeadlineExceeded) || calls != 2 || time.Since(start) != 2*time.Second {
			t.Fatalf("calls = %d, elapsed = %s, error = %v", calls, time.Since(start), err)
		}
	})
}
