package domainerror

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	"github.com/lovelykeycap/TripGo/internal/usecase/trip/positions/watch"
)

func Status(err error) error {
	if err == nil {
		return nil
	}
	var validation *domaintrip.ValidationError
	switch {
	case errors.As(err, &validation):
		return status.Error(codes.InvalidArgument, validation.Error())
	case errors.Is(err, domaintrip.ErrTripNotFound):
		return status.Error(codes.NotFound, domaintrip.ErrTripNotFound.Error())
	case errors.Is(err, domaintrip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, domaintrip.ErrTripCompleted.Error())
	case errors.Is(err, domaintrip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, domaintrip.ErrDriverBusy.Error())
	case errors.Is(err, watch.ErrSlowSubscriber):
		return status.Error(codes.ResourceExhausted, watch.ErrSlowSubscriber.Error())
	case errors.Is(err, watch.ErrStreamClosed):
		return status.Error(codes.Unavailable, watch.ErrStreamClosed.Error())
	default:
		return status.Error(codes.Internal, "internal error")
	}
}
