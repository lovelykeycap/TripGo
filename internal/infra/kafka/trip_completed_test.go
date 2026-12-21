package kafka

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	"github.com/lovelykeycap/TripGo/internal/model/outbox"
)

func TestTripCompletedRecord(t *testing.T) {
	const topic = "trip.events.v1"
	zone := time.FixedZone("MSK", 3*60*60)
	started := time.Date(2026, 8, 24, 15, 0, 0, 0, zone)
	finished := started.Add(18 * time.Minute)
	occurred := finished.Add(time.Second)
	trip := domaintrip.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 1450,
		Status: domaintrip.StatusCompleted, StartedAt: started, FinishedAt: &finished,
	}
	event, err := outbox.NewTripCompleted(trip, occurred)
	if err != nil {
		t.Fatal(err)
	}
	record := tripEventRecord(topic, event)
	if record.Topic != topic || string(record.Key) != trip.ID.String() {
		t.Errorf("topic = %q, key = %q", record.Topic, record.Key)
	}

	headers := make(map[string]string, len(record.Headers))
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	eventID := headers["event_id"]
	if id, err := uuid.Parse(eventID); err != nil || id == uuid.Nil {
		t.Fatalf("invalid event_id header: %q", eventID)
	}
	if want := map[string]string{
		"event_type": "trip.completed", "event_id": eventID, "content-type": "application/json",
	}; len(record.Headers) != len(want) || !reflect.DeepEqual(headers, want) {
		t.Errorf("headers = %v, want %v", record.Headers, want)
	}
	var got map[string]any
	if err := json.Unmarshal(record.Value, &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"event_id": eventID, "event_type": "trip.completed", "trip_id": trip.ID.String(),
		"user_id": trip.UserID.String(), "driver_id": trip.DriverID.String(), "price": float64(trip.Price),
		"started_at": "2026-08-24T12:00:00Z", "finished_at": "2026-08-24T12:18:00Z",
		"occurred_at": "2026-08-24T12:18:01Z",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("event = %v, want %v", got, want)
	}
}
