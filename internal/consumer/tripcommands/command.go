package tripcommands

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	"github.com/lovelykeycap/TripGo/internal/usecase/trip/create"
)

type jsonField struct {
	name string
	into any
}

func decodeCommand(body []byte) (uuid.UUID, create.Input, error) {
	var id uuid.UUID
	var input create.Input
	var start, end json.RawMessage
	var issuedAt time.Time
	err := decodeFields(body, "",
		jsonField{"command_id", &id},
		jsonField{"user_id", &input.UserID},
		jsonField{"driver_id", &input.DriverID},
		jsonField{"start_point", &start},
		jsonField{"end_point", &end},
		jsonField{"price", &input.Price},
		jsonField{"issued_at", &issuedAt},
	)
	if err != nil {
		return uuid.Nil, create.Input{}, err
	}
	if _, offset := issuedAt.Zone(); offset != 0 {
		return uuid.Nil, create.Input{}, &domaintrip.ValidationError{Field: "issued_at", Reason: "must be in UTC"}
	}
	if err := decodeFields(start, "start_point.",
		jsonField{"latitude", &input.StartPoint.Latitude}, jsonField{"longitude", &input.StartPoint.Longitude},
	); err != nil {
		return uuid.Nil, create.Input{}, err
	}
	if err := decodeFields(end, "end_point.",
		jsonField{"latitude", &input.EndPoint.Latitude}, jsonField{"longitude", &input.EndPoint.Longitude},
	); err != nil {
		return uuid.Nil, create.Input{}, err
	}
	return id, input, nil
}

func decodeFields(body []byte, prefix string, required ...jsonField) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return fmt.Errorf("decode command object: %w", err)
	}
	for _, field := range required {
		value, ok := fields[field.name]
		if !ok || bytes.Equal(value, []byte("null")) {
			return &domaintrip.ValidationError{Field: prefix + field.name, Reason: "is required and must not be null"}
		}
		if err := json.Unmarshal(value, field.into); err != nil {
			return fmt.Errorf("decode %s: %w", prefix+field.name, err)
		}
	}
	return nil
}
