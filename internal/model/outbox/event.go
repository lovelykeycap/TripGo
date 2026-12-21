package outbox

import (
	"time"

	"github.com/google/uuid"
)

type Event struct {
	ID          uuid.UUID
	AggregateID uuid.UUID
	EventType   string
	Payload     []byte
	Attempts    int
}

type Result struct {
	ID    uuid.UUID
	Err   error
	Delay time.Duration
}
