package outbox

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
)

const tripCompletedType = "trip.completed"

type tripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

func NewTripCompleted(trip domaintrip.Trip, at time.Time) (Event, error) {
	if trip.FinishedAt == nil {
		return Event{}, errors.New("completed trip has no finish time")
	}
	id, err := uuid.NewV7()
	if err != nil {
		return Event{}, fmt.Errorf("generate event ID: %w", err)
	}
	body, err := json.Marshal(tripCompletedEvent{
		EventID: id, EventType: tripCompletedType, TripID: trip.ID,
		UserID: trip.UserID, DriverID: trip.DriverID, Price: trip.Price,
		StartedAt: trip.StartedAt.UTC(), FinishedAt: trip.FinishedAt.UTC(), OccurredAt: at.UTC(),
	})
	if err != nil {
		return Event{}, fmt.Errorf("encode trip completed event: %w", err)
	}

	return Event{ID: id, AggregateID: trip.ID, EventType: tripCompletedType, Payload: body}, nil
}
