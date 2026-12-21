package convert_test

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/convert"
)

func TestTimestamp(t *testing.T) {
	var zero time.Time
	for _, value := range []*timestamppb.Timestamp{nil, {Nanos: -1}, {Seconds: 253402300800}} {
		got, err := convert.Timestamp("recorded_at", value)
		var validation *domaintrip.ValidationError
		if !got.IsZero() || !errors.As(err, &validation) || validation.Field != "recorded_at" {
			t.Errorf("timestamp %v gave %v, %v", value, got, err)
		}
	}
	got, err := convert.Timestamp("recorded_at", timestamppb.New(zero))
	if err != nil || !got.IsZero() {
		t.Errorf("zero time = %v, %v", got, err)
	}
	epoch, err := convert.Timestamp("recorded_at", &timestamppb.Timestamp{})
	if err != nil || !epoch.Equal(time.Unix(0, 0)) {
		t.Errorf("empty protobuf timestamp = %v, %v", epoch, err)
	}
}

func TestTripTimestamps(t *testing.T) {
	zero := time.Time{}
	west := time.FixedZone("west", -7200)
	at := time.Date(2026, 12, 7, 11, 0, 0, 2000, west)
	got := convert.Trip(domaintrip.Trip{FinishedAt: &zero, LastPositionAt: &at, Status: domaintrip.StatusCompleted})
	if got.GetStartedAt() == nil || !got.GetStartedAt().AsTime().IsZero() ||
		got.GetFinishedAt() == nil || !got.GetFinishedAt().AsTime().IsZero() ||
		got.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED {
		t.Errorf("unexpected trip: %v", got)
	}
	if convert.Trip(domaintrip.Trip{}).GetFinishedAt() != nil {
		t.Error("absent finished_at became a timestamp")
	}
	if timestamp := got.GetLastPositionAt(); timestamp == nil || !timestamp.AsTime().Equal(at) || timestamp.AsTime().Location() != time.UTC {
		t.Errorf("last_position_at = %v, want %s UTC", timestamp, at)
	}
}
