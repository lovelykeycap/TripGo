package finish

import (
	"context"

	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/convert"
)

type Handler struct {
	tripFinisher tripFinisher
}

func New(tripFinisher tripFinisher) *Handler {
	return &Handler{tripFinisher: tripFinisher}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, err
	}
	trip, err := h.tripFinisher.Finish(ctx, id)
	if err != nil {
		return nil, err
	}
	return convert.Trip(trip), nil
}
