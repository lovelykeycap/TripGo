package create

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	"github.com/lovelykeycap/TripGo/internal/usecase/trip/tracing"
)

func (s *Usecase) CreateFromCommand(ctx context.Context, commandID uuid.UUID, input Input) (created bool, err error) {
	ctx, span := s.tracer.Start(ctx, "create trip from command")
	defer span.End()

	if commandID == uuid.Nil {
		err := &domaintrip.ValidationError{Field: "command_id", Reason: "must be a nonzero UUID"}
		tracing.RecordError(span, err)
		return false, err
	}

	newTrip, err := buildTrip(input)
	if err != nil {
		tracing.RecordError(span, err)
		return false, fmt.Errorf("create trip from command: %w", err)
	}

	var duplicate bool
	err = s.txManager.Do(ctx, func(txCtx context.Context) error {
		processed, err := s.commandRepo.LockAndCheck(txCtx, commandID)
		if err != nil {
			return err
		}
		if processed {
			duplicate = true
			return nil
		}
		if err := s.storeTrip(txCtx, newTrip); err != nil {
			return err
		}
		return s.commandRepo.Add(txCtx, commandID, newTrip.ID)
	})
	if err != nil {
		tracing.RecordError(span, err)
		return false, fmt.Errorf("create trip from command: %w", err)
	}
	if duplicate {
		return false, nil
	}
	s.recordCreated(ctx, newTrip.ID)
	return true, nil
}
