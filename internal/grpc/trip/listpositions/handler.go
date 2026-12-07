package listpositions

import (
	"context"

	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/convert"
)

type Handler struct {
	positionLister positionLister
}

func New(positionLister positionLister) *Handler {
	return &Handler{positionLister: positionLister}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, err
	}
	positions, err := h.positionLister.List(ctx, id)
	if err != nil {
		return nil, err
	}
	result := make([]*tripv1.Position, 0, len(positions))
	for _, position := range positions {
		result = append(result, convert.Position(position))
	}
	return &tripv1.ListPositionsResponse{Positions: result}, nil
}
