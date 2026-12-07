package watch

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
)

var (
	ErrSlowSubscriber = errors.New("position subscriber is too slow")
	ErrStreamClosed   = errors.New("position subscriptions are closed")
)

type Usecase struct {
	trips      tripRepository
	subscriber positionSubscriber
}

func New(trips tripRepository, subscriber positionSubscriber) *Usecase {
	return &Usecase{trips: trips, subscriber: subscriber}
}

func (s *Usecase) Subscribe(ctx context.Context, tripID uuid.UUID) (Subscription, error) {
	sub, err := s.subscriber.Subscribe(ctx, tripID)
	if err != nil {
		return Subscription{}, err
	}
	value, err := s.trips.Get(sub.Context, tripID)
	if cause := context.Cause(sub.Context); cause != nil {
		sub.Close()
		return Subscription{}, cause
	}
	if err != nil {
		sub.Close()
		return Subscription{}, fmt.Errorf("get trip for position subscription: %w", err)
	}
	if value.Status != domaintrip.StatusActive {
		sub.Close()
		return Subscription{}, domaintrip.ErrTripCompleted
	}
	return sub, nil
}
