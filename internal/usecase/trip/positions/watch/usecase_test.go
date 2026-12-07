package watch_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	"github.com/lovelykeycap/TripGo/internal/infra/positionstream"
	"github.com/lovelykeycap/TripGo/internal/usecase/trip/positions/watch"
)

func TestSubscribeWhileTripFinishes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tripID := uuid.New()
	hub := positionstream.New(1)
	repo := NewMocktripRepository(gomock.NewController(t))
	reading, release := make(chan struct{}), make(chan struct{})
	repo.EXPECT().Get(gomock.Any(), tripID).DoAndReturn(func(ctx context.Context, _ uuid.UUID) (domaintrip.Trip, error) {
		close(reading)
		select {
		case <-release:
			return domaintrip.Trip{ID: tripID, Status: domaintrip.StatusActive}, nil
		case <-ctx.Done():
			return domaintrip.Trip{}, ctx.Err()
		}
	})
	usecase := watch.New(repo, hub)
	type result struct {
		sub watch.Subscription
		err error
	}
	ready := make(chan result, 1)
	go func() {
		sub, err := usecase.Subscribe(ctx, tripID)
		ready <- result{sub: sub, err: err}
	}()
	select {
	case <-reading:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	hub.Finish(tripID)
	close(release)
	select {
	case got := <-ready:
		if got.err != nil {
			t.Fatal(got.err)
		}
		defer got.sub.Close()
		select {
		case _, ok := <-got.sub.Positions:
			if ok {
				t.Fatal("finished trip delivered a position")
			}
		default:
			t.Fatal("subscription missed the completion notification")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
