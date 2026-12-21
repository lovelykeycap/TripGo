package trip

import (
	"context"

	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/addposition"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/create"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/finish"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/get"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/listpositions"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/watchpositions"
)

type Handlers struct {
	Create         *create.Handler
	Get            *get.Handler
	Finish         *finish.Handler
	AddPosition    *addposition.Handler
	ListPositions  *listpositions.Handler
	WatchPositions *watchpositions.Handler
}

type Service struct {
	tripv1.UnimplementedTripServiceServer
	handlers Handlers
}

func New(handlers Handlers) *Service {
	return &Service{handlers: handlers}
}

func (s *Service) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.handlers.Create.Handle(ctx, req)
}

func (s *Service) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.handlers.Get.Handle(ctx, req)
}

func (s *Service) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.handlers.Finish.Handle(ctx, req)
}

func (s *Service) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.handlers.AddPosition.Handle(ctx, req)
}

func (s *Service) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return s.handlers.ListPositions.Handle(ctx, req)
}

func (s *Service) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer) error {
	return s.handlers.WatchPositions.Handle(req, stream)
}
