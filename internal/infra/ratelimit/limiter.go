package ratelimit

import (
	"context"
	"errors"
	"sync"
	"time"
)

var ErrThrottled = errors.New("rate limit exceeded")

const unitsPerToken = int64(time.Second)

type Limiter struct {
	mu       sync.Mutex
	rps      int64
	capacity int64
	balance  int64
	last     time.Time
}

func New(rps, burst int32) *Limiter {
	capacity := int64(burst) * unitsPerToken
	return &Limiter{rps: int64(rps), capacity: capacity, balance: capacity, last: time.Now()}
}

func (l *Limiter) Allow(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}

	now := time.Now()
	elapsed := now.Sub(l.last).Nanoseconds()
	l.last = now
	if l.rps > 0 && elapsed > (l.capacity-l.balance)/l.rps {
		l.balance = l.capacity
	} else {
		l.balance += elapsed * l.rps
	}

	if l.balance < unitsPerToken {
		return ErrThrottled
	}
	l.balance -= unitsPerToken
	return nil
}
