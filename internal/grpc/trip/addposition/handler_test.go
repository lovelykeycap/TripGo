package addposition_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/domainerror"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/addposition"
	positioncreate "github.com/lovelykeycap/TripGo/internal/usecase/trip/positions/create"
)

func TestHandle(t *testing.T) {
	id := uuid.New()
	at := time.Unix(1, 2000).UTC()
	point := domaintrip.Coordinates{Latitude: 55, Longitude: 37}
	input := positioncreate.Input{TripID: id, Coordinates: point, RecordedAt: at}

	tests := []struct {
		name             string
		invalidTimestamp bool
		err              error
		code             codes.Code
	}{
		{name: "success"},
		{name: "invalid timestamp", invalidTimestamp: true, code: codes.InvalidArgument},
		{name: "invalid point", err: &domaintrip.ValidationError{Field: "coordinates", Reason: "invalid"}, code: codes.InvalidArgument},
		{name: "not found", err: domaintrip.ErrTripNotFound, code: codes.NotFound},
		{name: "completed", err: domaintrip.ErrTripCompleted, code: codes.FailedPrecondition},
		{name: "internal error", err: errors.New("database failure"), code: codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			usecase := NewMockpositionCreator(gomock.NewController(t))
			request := &tripv1.AddPositionRequest{
				TripId: id.String(), Coordinates: &tripv1.Coordinates{Latitude: point.Latitude, Longitude: point.Longitude},
				RecordedAt: timestamppb.New(at),
			}
			if tt.invalidTimestamp {
				request.RecordedAt.Nanos = -1
			} else {
				usecase.EXPECT().Create(gomock.Any(), input).Return(domaintrip.Position{ID: 1, TripID: id, Coordinates: point, RecordedAt: at}, tt.err)
			}
			got, err := addposition.New(usecase).Handle(t.Context(), request)
			if code := status.Code(domainerror.Status(err)); code != tt.code {
				t.Fatalf("code = %s, want %s: %v", code, tt.code, err)
			}
			if tt.code == codes.OK && (got.GetId() != 1 || got.GetTripId() != id.String() || !got.GetRecordedAt().AsTime().Equal(at)) {
				t.Errorf("unexpected position: %v", got)
			}
		})
	}
}
