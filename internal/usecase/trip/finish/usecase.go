package finish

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
	txManager   txManager
	tracer      trace.Tracer
	logger      *slog.Logger
	metrics     tripMetrics
	publisher   tripCompletedPublisher
	stream      positionStream
}

func New(
	tripRepo tripRepository,
	historyRepo tripHistoryRepository,
	txManager txManager,
	tracer trace.Tracer,
	logger *slog.Logger,
	metrics tripMetrics,
	publisher tripCompletedPublisher,
	stream positionStream,
) *Usecase {
	return &Usecase{
		tripRepo:    tripRepo,
		historyRepo: historyRepo,
		txManager:   txManager,
		tracer:      tracer,
		logger:      logger,
		metrics:     metrics,
		publisher:   publisher,
		stream:      stream,
	}
}

func (s *Usecase) Finish(ctx context.Context, id uuid.UUID) (domaintrip.Trip, error) {
	ctx, span := s.tracer.Start(ctx, "finish trip")
	defer span.End()

	result, err := s.tripRepo.Get(ctx, id)
	if err != nil {
		tracing.RecordError(span, err)
		return domaintrip.Trip{}, fmt.Errorf("get trip to finish: %w", err)
	}

	fromStatus := result.Status
	finishedAt := time.Now().UTC().Truncate(time.Microsecond)
	if err := result.Finish(finishedAt); err != nil {
		tracing.RecordError(span, err)
		return domaintrip.Trip{}, fmt.Errorf("finish trip: %w", err)
	}
	change := domaintrip.StatusChange{
		TripID:     result.ID,
		FromStatus: &fromStatus,
		ToStatus:   result.Status,
		ChangedAt:  finishedAt,
	}

	if err := s.store(ctx, result, change); err != nil {
		tracing.RecordError(span, err)
		return domaintrip.Trip{}, fmt.Errorf("finish trip: %w", err)
	}
	s.metrics.RecordCompleted(ctx)
	s.logger.InfoContext(ctx, "trip completed", "trip_id", result.ID)
	if err := s.publisher.PublishTripCompleted(ctx, result); err != nil {
		s.logger.ErrorContext(ctx, "failed to publish trip.completed", "trip_id", result.ID, "error", err)
	}
	return result, nil
}

func (s *Usecase) store(ctx context.Context, result domaintrip.Trip, change domaintrip.StatusChange) error {
	unlock, err := s.stream.Lock(ctx, result.ID)
	if err != nil {
		return err
	}
	defer unlock()

	if err := s.txManager.Do(ctx, func(txCtx context.Context) error {
		if err := s.tripRepo.Finish(txCtx, result); err != nil {
			return err
		}
		return s.historyRepo.Add(txCtx, change)
	}); err != nil {
		return err
	}
	s.stream.Finish(result.ID)
	return nil
}
