package addposition

import (
	"context"

	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/convert"
	positioncreate "github.com/lovelykeycap/TripGo/internal/usecase/trip/positions/create"
)

type Handler struct {
	positionCreator positionCreator
}

func New(positionCreator positionCreator) *Handler {
	return &Handler{positionCreator: positionCreator}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, err
	}
	point, err := convert.Coordinates("coordinates", req.GetCoordinates())
	if err != nil {
		return nil, err
	}
	at, err := convert.Timestamp("recorded_at", req.GetRecordedAt())
	if err != nil {
		return nil, err
	}

	position, err := h.positionCreator.Create(ctx, positioncreate.Input{TripID: id, Coordinates: point, RecordedAt: at})
	if err != nil {
		return nil, err
	}
	return convert.Position(position), nil
}
