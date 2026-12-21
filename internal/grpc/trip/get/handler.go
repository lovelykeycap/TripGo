package get

import (
	"context"

	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/convert"
)

type Handler struct {
	tripGetter tripGetter
}

func New(tripGetter tripGetter) *Handler {
	return &Handler{tripGetter: tripGetter}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, err
	}
	trip, err := h.tripGetter.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return convert.Trip(trip), nil
}
