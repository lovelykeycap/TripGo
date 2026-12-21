package watchpositions

import (
	"context"
	"errors"
	"time"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/convert"
	"github.com/lovelykeycap/TripGo/internal/usecase/trip/positions/watch"
)

type Handler struct {
	subscriber   positionSubscriber
	writeTimeout time.Duration
}

func New(subscriber positionSubscriber, writeTimeout time.Duration) *Handler {
	return &Handler{subscriber: subscriber, writeTimeout: writeTimeout}
}

func (h *Handler) Handle(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer) error {
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return err
	}
	sub, err := h.subscriber.Subscribe(stream.Context(), id)
	if err != nil {
		return err
	}
	defer sub.Close()
	if err := stream.SendHeader(nil); err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(sub.Context)
	defer cancel(nil)
	result := make(chan error, 1)
	go func() {
		result <- h.send(ctx, cancel, stream, sub.Positions)
	}()
	select {
	case <-ctx.Done():
	case err = <-result:
	}
	if cause := context.Cause(ctx); cause != nil {
		err = cause
	}
	if errors.Is(err, watch.ErrStreamClosed) {
		return nil
	}
	return err
}

func (h *Handler) send(ctx context.Context, cancel context.CancelCauseFunc, stream tripv1.TripService_WatchTripPositionsServer, positions <-chan domaintrip.Position) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case position, ok := <-positions:
			if !ok {
				return nil
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			timer := time.AfterFunc(h.writeTimeout, func() { cancel(watch.ErrSlowSubscriber) })
			err := stream.Send(convert.Position(position))
			if !timer.Stop() {
				return watch.ErrSlowSubscriber
			}
			if err != nil {
				return err
			}
		}
	}
}
