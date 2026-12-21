package convert

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
)

func Trip(trip domaintrip.Trip) *tripv1.Trip {
	return &tripv1.Trip{
		Id:             trip.ID.String(),
		UserId:         trip.UserID.String(),
		DriverId:       trip.DriverID.String(),
		StartPoint:     coordinates(trip.StartPoint),
		EndPoint:       coordinates(trip.EndPoint),
		Price:          trip.Price,
		Status:         tripStatus(trip.Status),
		StartedAt:      timestamppb.New(trip.StartedAt),
		FinishedAt:     optionalTimestamp(trip.FinishedAt),
		LastPositionAt: optionalTimestamp(trip.LastPositionAt),
	}
}

func Position(position domaintrip.Position) *tripv1.Position {
	return &tripv1.Position{
		Id:          position.ID,
		TripId:      position.TripID.String(),
		Coordinates: coordinates(position.Coordinates),
		RecordedAt:  timestamppb.New(position.RecordedAt),
	}
}

func coordinates(point domaintrip.Coordinates) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: point.Latitude, Longitude: point.Longitude}
}

func tripStatus(status domaintrip.Status) tripv1.TripStatus {
	switch status {
	case domaintrip.StatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case domaintrip.StatusCompleted:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}
}

func optionalTimestamp(at *time.Time) *timestamppb.Timestamp {
	if at == nil {
		return nil
	}
	return timestamppb.New(*at)
}
