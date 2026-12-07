package convert

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
)

func UUID(field, value string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil {
		return uuid.Nil, &domaintrip.ValidationError{Field: field, Reason: "must be a UUID"}
	}
	return id, nil
}

func Coordinates(field string, value *tripv1.Coordinates) (domaintrip.Coordinates, error) {
	if value == nil {
		return domaintrip.Coordinates{}, &domaintrip.ValidationError{Field: field, Reason: "is required"}
	}
	return domaintrip.Coordinates{Latitude: value.GetLatitude(), Longitude: value.GetLongitude()}, nil
}

func Timestamp(field string, value *timestamppb.Timestamp) (time.Time, error) {
	if value == nil {
		return time.Time{}, &domaintrip.ValidationError{Field: field, Reason: "is required"}
	}
	if err := value.CheckValid(); err != nil {
		return time.Time{}, &domaintrip.ValidationError{Field: field, Reason: "must be a valid timestamp"}
	}
	return value.AsTime(), nil
}
