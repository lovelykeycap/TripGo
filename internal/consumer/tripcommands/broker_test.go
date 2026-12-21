package tripcommands

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/lovelykeycap/TripGo/internal/infra/retry"
)

func TestBrokerStepWaitsForSlotBeforeStartingTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newBrokerTestConsumer(t)
		c.slots <- struct{}{}
		time.AfterFunc(3*time.Second, func() { <-c.slots })
		start := time.Now()
		calls := 0
		err := c.runBrokerStep(t.Context(), c.pollCtx, c.commit, func(ctx context.Context) error {
			calls++
			deadline, _ := ctx.Deadline()
			if want := start.Add(3*time.Second + c.commit.timeout); !deadline.Equal(want) {
				t.Fatalf("commit deadline = %s, want %s", deadline, want)
			}
			return nil
		})
		if err != nil || calls != 1 || len(c.slots) != 0 {
			t.Fatalf("commit error = %v, calls = %d, busy slots = %d", err, calls, len(c.slots))
		}
	})
}

func TestBrokerStepBudget(t *testing.T) {
	for _, tt := range []struct {
		name      string
		failure   error
		wantCalls int
		elapsed   time.Duration
	}{
		{"attempt limit", kerr.RequestTimedOut, 2, 100 * time.Millisecond},
		{"timeout", context.DeadlineExceeded, 2, 2 * time.Second},
		{"permanent failure", kerr.TopicAuthorizationFailed, 1, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newBrokerTestConsumer(t)
				start := time.Now()
				calls := 0
				err := c.runBrokerStep(t.Context(), c.pollCtx, c.commit, func(ctx context.Context) error {
					calls++
					if deadline, _ := ctx.Deadline(); !deadline.Equal(start.Add(c.commit.timeout)) {
						t.Fatalf("attempt %d deadline changed to %s", calls, deadline)
					}
					if tt.failure == context.DeadlineExceeded && calls == 2 {
						<-ctx.Done()
						return ctx.Err()
					}
					return tt.failure
				})
				if !errors.Is(err, tt.failure) || calls != tt.wantCalls || time.Since(start) != tt.elapsed || len(c.slots) != 0 {
					t.Fatalf("error = %v, calls = %d, elapsed = %s, busy slots = %d", err, calls, time.Since(start), len(c.slots))
				}
			})
		})
	}
}

func TestBrokerStepStopsDuringBackoff(t *testing.T) {
	for _, reason := range []string{"shutdown", "revoke"} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newBrokerTestConsumer(t)
				active, revoke := context.WithCancel(c.pollCtx)
				defer revoke()
				done := make(chan error, 1)
				calls := 0
				go func() {
					done <- c.runBrokerStep(t.Context(), active, c.commit, func(context.Context) error {
						calls++
						return kerr.RequestTimedOut
					})
				}()
				synctest.Wait()
				if calls != 1 || len(c.slots) != 0 {
					t.Fatalf("calls = %d, busy slots = %d", calls, len(c.slots))
				}
				start := time.Now()
				if reason == "shutdown" {
					c.stopPoll()
				} else {
					revoke()
				}
				if err := <-done; !errors.Is(err, context.Canceled) || calls != 1 || time.Since(start) != 0 {
					t.Fatalf("error = %v, calls = %d, elapsed = %s", err, calls, time.Since(start))
				}
			})
		})
	}
}

func TestRevokeCancelsRedelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newBrokerTestConsumer(t)
		active, revoke := context.WithCancel(c.pollCtx)
		worker := &partitionWorker{}
		done := make(chan bool, 1)
		go func() {
			done <- c.scheduleRedelivery(active, worker, &kgo.Record{}, &delivery{}, kerr.RequestTimedOut)
		}()
		synctest.Wait()
		start := time.Now()
		revoke()
		if scheduled := <-done; scheduled || worker.rewind != nil || time.Since(start) != 0 {
			t.Fatalf("scheduled = %v, rewind = %v, elapsed = %s", scheduled, worker.rewind, time.Since(start))
		}
	})
}

func newBrokerTestConsumer(t *testing.T) *Consumer {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	policy := retry.Policy{MaxAttempts: 2, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2}
	commit, err := newBrokerStep("kafka.commit", 2*time.Second, policy, logger, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	pollCtx, stopPoll := context.WithCancel(t.Context())
	t.Cleanup(stopPoll)
	return &Consumer{
		commit: commit, backoff: policy, logger: logger,
		pollCtx: pollCtx, stopPoll: stopPoll, slots: make(chan struct{}, 1),
	}
}
