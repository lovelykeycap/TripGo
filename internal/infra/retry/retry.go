package retry

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"math"
	"net"
	"time"
)

type Policy struct {
	MaxAttempts int
	Initial     time.Duration
	Max         time.Duration
	Multiplier  float64
	Jitter      float64
}

type Decision struct {
	Retry bool
	After *time.Duration
}

func After(delay time.Duration) Decision {
	return Decision{Retry: true, After: &delay}
}

func IsTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func (p Policy) Delay(attempt int) time.Duration {
	var buf [4]byte
	_, _ = rand.Read(buf[:])
	return p.delay(attempt, float64(binary.BigEndian.Uint32(buf[:]))/math.MaxUint32)
}

func (p Policy) delay(attempt int, sample float64) time.Duration {
	base := min(float64(p.Max), float64(p.Initial)*math.Pow(p.Multiplier, float64(attempt)))
	delay := base * (1 + (2*sample-1)*p.Jitter)
	if delay >= float64(p.Max) {
		return p.Max
	}
	return time.Duration(delay)
}

func (p Policy) Do(ctx context.Context, call func(context.Context) (Decision, error)) error {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		decision, err := call(ctx)
		if err == nil || !decision.Retry || errors.Is(err, context.Canceled) || attempt+1 >= p.MaxAttempts {
			return err
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}

		var delay time.Duration
		if decision.After != nil {
			delay = *decision.After
		} else {
			delay = p.Delay(attempt)
		}
		if deadline, ok := ctx.Deadline(); ok && delay >= time.Until(deadline) {
			return err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
