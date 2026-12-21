package positionstream

import (
	"context"

	"github.com/google/uuid"
)

func (h *Hub) Lock(ctx context.Context, tripID uuid.UUID) (func(), error) {
	h.mu.Lock()
	entry := h.trip(tripID)
	entry.writers++
	h.mu.Unlock()

	select {
	case entry.gate <- struct{}{}:
		unlock := func() {
			<-entry.gate
			h.releaseWriter(tripID, entry)
		}
		if err := ctx.Err(); err != nil {
			unlock()
			return nil, err
		}
		return unlock, nil
	case <-ctx.Done():
		h.releaseWriter(tripID, entry)
		return nil, ctx.Err()
	}
}

func (h *Hub) releaseWriter(id uuid.UUID, entry *tripStream) {
	h.mu.Lock()
	defer h.mu.Unlock()
	entry.writers--
	h.removeTrip(id, entry)
}
