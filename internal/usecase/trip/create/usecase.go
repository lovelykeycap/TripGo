package create

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	"github.com/lovelykeycap/TripGo/internal/usecase/trip/tracing"
)

type Usecase struct {
	tripRepo    tripRepository
	historyRepo tripHistoryRepository
	commandRepo processedCommandRepository
	txManager   txManager
	tracer      trace.Tracer
	logger      *slog.Logger
	metrics     tripMetrics
}

func New(
	tripRepo tripRepository,
	historyRepo tripHistoryRepository,
	commandRepo processedCommandRepository,
	txManager txManager,
	tracer trace.Tracer,
	logger *slog.Logger,
	metrics tripMetrics,
) *Usecase {
	return &Usecase{
		tripRepo:    tripRepo,
		historyRepo: historyRepo,
		commandRepo: commandRepo,
		txManager:   txManager,
		tracer:      tracer,
		logger:      logger,
		metrics:     metrics,
	}
}

func (s *Usecase) Create(ctx context.Context, input Input) (domaintrip.Trip, error) {
	ctx, span := s.tracer.Start(ctx, "create trip")
	defer span.End()

	newTrip, err := buildTrip(input)
	if err != nil {
		tracing.RecordError(span, err)
		return domaintrip.Trip{}, fmt.Errorf("create trip: %w", err)
	}

	err = s.txManager.Do(ctx, func(txCtx context.Context) error {
		return s.storeTrip(txCtx, newTrip)
	})
	if err != nil {
		tracing.RecordError(span, err)
		return domaintrip.Trip{}, fmt.Errorf("create trip: %w", err)
	}
	s.recordCreated(ctx, newTrip.ID)
	return newTrip, nil
}

func buildTrip(input Input) (domaintrip.Trip, error) {
	now := time.Now().Truncate(time.Microsecond).UTC()
	return domaintrip.New(input.UserID, input.DriverID, input.StartPoint, input.EndPoint, input.Price, now)
}

func (s *Usecase) storeTrip(ctx context.Context, newTrip domaintrip.Trip) error {
	if err := s.tripRepo.Create(ctx, newTrip); err != nil {
		return err
	}
	return s.historyRepo.Add(ctx, domaintrip.StatusChange{
		TripID:    newTrip.ID,
		ToStatus:  newTrip.Status,
		ChangedAt: newTrip.CreatedAt,
	})
}

func (s *Usecase) recordCreated(ctx context.Context, tripID uuid.UUID) {
	s.metrics.RecordCreated(ctx)
	s.logger.InfoContext(ctx, "trip created", "trip_id", tripID)
}
