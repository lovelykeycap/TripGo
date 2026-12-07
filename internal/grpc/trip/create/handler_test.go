package create_test

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/domainerror"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/create"
	tripcreate "github.com/lovelykeycap/TripGo/internal/usecase/trip/create"
)

func TestHandle(t *testing.T) {
	id, user, driver := uuid.New(), uuid.New(), uuid.New()
	start, end := domaintrip.Coordinates{Latitude: 55}, domaintrip.Coordinates{Longitude: 37}
	input := tripcreate.Input{UserID: user, DriverID: driver, StartPoint: start, EndPoint: end, Price: 500}
	tests := []struct {
		name         string
		missingPoint bool
		err          error
		code         codes.Code
	}{
		{name: "success"},
		{name: "missing point", missingPoint: true, code: codes.InvalidArgument},
		{name: "domain validation", err: &domaintrip.ValidationError{Field: "price", Reason: "invalid"}, code: codes.InvalidArgument},
		{name: "busy driver", err: domaintrip.ErrDriverBusy, code: codes.AlreadyExists},
		{name: "internal error", err: errors.New("database failure"), code: codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			usecase := NewMocktripCreator(gomock.NewController(t))
			request := &tripv1.CreateTripRequest{
				UserId: user.String(), DriverId: driver.String(), Price: input.Price,
				StartPoint: &tripv1.Coordinates{Latitude: start.Latitude},
				EndPoint:   &tripv1.Coordinates{Longitude: end.Longitude},
			}
			if tt.missingPoint {
				request.StartPoint = nil
			} else {
				usecase.EXPECT().Create(gomock.Any(), input).Return(domaintrip.Trip{ID: id, Price: input.Price}, tt.err)
			}
			got, err := create.New(usecase).Handle(t.Context(), request)
			if code := status.Code(domainerror.Status(err)); code != tt.code {
				t.Fatalf("code = %s, want %s: %v", code, tt.code, err)
			}
			if tt.code == codes.OK && (got.GetId() != id.String() || got.GetPrice() != input.Price) {
				t.Errorf("unexpected trip: %v", got)
			}
		})
	}
}
