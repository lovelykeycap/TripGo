package finish_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/domainerror"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/finish"
)

func TestHandle(t *testing.T) {
	id := uuid.New()
	stored := domaintrip.Trip{ID: id}
	want := &tripv1.Trip{Id: id.String(), UserId: uuid.Nil.String(), DriverId: uuid.Nil.String(), StartPoint: &tripv1.Coordinates{}, EndPoint: &tripv1.Coordinates{}, StartedAt: timestamppb.New(time.Time{})}
	tests := []struct {
		name string
		id   string
		err  error
		code codes.Code
	}{
		{name: "success", id: id.String()},
		{name: "invalid UUID", code: codes.InvalidArgument},
		{name: "not found", id: id.String(), err: domaintrip.ErrTripNotFound, code: codes.NotFound},
		{name: "completed", id: id.String(), err: domaintrip.ErrTripCompleted, code: codes.FailedPrecondition},
		{name: "internal error", id: id.String(), err: errors.New("database failure"), code: codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			usecase := NewMocktripFinisher(gomock.NewController(t))
			if tt.id != "" {
				usecase.EXPECT().Finish(gomock.Any(), id).Return(stored, tt.err)
			}
			got, err := finish.New(usecase).Handle(t.Context(), &tripv1.FinishTripRequest{TripId: tt.id})
			if code := status.Code(domainerror.Status(err)); code != tt.code {
				t.Fatalf("code = %s, want %s: %v", code, tt.code, err)
			}
			if tt.code == codes.OK && !proto.Equal(got, want) {
				t.Errorf("response = %v, want %v", got, want)
			}
		})
	}
}
