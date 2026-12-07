package create

import (
	"context"

	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/convert"
	tripcreate "github.com/lovelykeycap/TripGo/internal/usecase/trip/create"
)

type Handler struct {
	tripCreator tripCreator
}

func New(tripCreator tripCreator) *Handler {
	return &Handler{tripCreator: tripCreator}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	userID, err := convert.UUID("user_id", req.GetUserId())
	if err != nil {
		return nil, err
	}
	driverID, err := convert.UUID("driver_id", req.GetDriverId())
	if err != nil {
		return nil, err
	}
	startPoint, err := convert.Coordinates("start_point", req.GetStartPoint())
	if err != nil {
		return nil, err
	}
	endPoint, err := convert.Coordinates("end_point", req.GetEndPoint())
	if err != nil {
		return nil, err
	}

	trip, err := h.tripCreator.Create(ctx, tripcreate.Input{
		UserID: userID, DriverID: driverID, StartPoint: startPoint, EndPoint: endPoint, Price: req.GetPrice(),
	})
	if err != nil {
		return nil, err
	}
	return convert.Trip(trip), nil
}
