package watchpositions_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/watchpositions"
	"github.com/lovelykeycap/TripGo/internal/usecase/trip/positions/watch"
)

type contextStream struct {
	tripv1.TripService_WatchTripPositionsServer
	ctx context.Context
}

func (s contextStream) Context() context.Context {
	return s.ctx
}

func TestWatchRejectsInvalidOrUnavailableTrip(t *testing.T) {
	ctrl := gomock.NewController(t)
	subscriber := NewMockpositionSubscriber(ctrl)
	handler := watchpositions.New(subscriber, time.Second)
	stream := contextStream{ctx: t.Context()}
	var validation *domaintrip.ValidationError
	if err := handler.Handle(&tripv1.WatchTripPositionsRequest{TripId: "bad-id"}, stream); !errors.As(err, &validation) {
		t.Fatalf("invalid trip ID returned %v", err)
	}
	for _, want := range []error{domaintrip.ErrTripNotFound, domaintrip.ErrTripCompleted, watch.ErrStreamClosed} {
		id := uuid.New()
		subscriber.EXPECT().Subscribe(t.Context(), id).Return(watch.Subscription{}, want)
		if err := handler.Handle(&tripv1.WatchTripPositionsRequest{TripId: id.String()}, stream); !errors.Is(err, want) {
			t.Errorf("Handle() error = %v, want %v", err, want)
		}
	}
}
