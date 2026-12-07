package positionstream

import (
	"context"
	"sync"

	"github.com/google/uuid"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	"github.com/lovelykeycap/TripGo/internal/usecase/trip/positions/watch"
)

type Hub struct {
	mu         sync.Mutex
	trips      map[uuid.UUID]*tripStream
	closed     bool
	bufferSize int
}

type tripStream struct {
	gate        chan struct{}
	writers     int
	subscribers map[*subscriber]struct{}
}

type subscriber struct {
	positions chan domaintrip.Position
	cancel    context.CancelCauseFunc
	finished  bool
}

func New(bufferSize int) *Hub {
	return &Hub{trips: make(map[uuid.UUID]*tripStream), bufferSize: bufferSize}
}

func (h *Hub) Subscribe(ctx context.Context, tripID uuid.UUID) (watch.Subscription, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return watch.Subscription{}, watch.ErrStreamClosed
	}
	if err := ctx.Err(); err != nil {
		return watch.Subscription{}, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	sub := &subscriber{positions: make(chan domaintrip.Position, h.bufferSize), cancel: cancel}
	entry := h.trip(tripID)
	entry.subscribers[sub] = struct{}{}
	return watch.Subscription{
		Positions: sub.positions, Context: ctx, Close: func() {
			cancel(nil)
			h.mu.Lock()
			defer h.mu.Unlock()
			delete(entry.subscribers, sub)
			h.removeTrip(tripID, entry)
		},
	}, nil
}

func (h *Hub) Publish(position domaintrip.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()
	entry := h.trips[position.TripID]
	if entry == nil {
		return
	}
	for sub := range entry.subscribers {
		if sub.finished {
			continue
		}
		select {
		case sub.positions <- position:
		default:
			sub.cancel(watch.ErrSlowSubscriber)
			delete(entry.subscribers, sub)
		}
	}
	h.removeTrip(position.TripID, entry)
}

func (h *Hub) Finish(tripID uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if entry := h.trips[tripID]; entry != nil {
		for sub := range entry.subscribers {
			if !sub.finished {
				sub.finished = true
				close(sub.positions)
			}
		}
	}
}

func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for id, entry := range h.trips {
		for sub := range entry.subscribers {
			sub.cancel(watch.ErrStreamClosed)
		}
		clear(entry.subscribers)
		h.removeTrip(id, entry)
	}
}

func (h *Hub) trip(id uuid.UUID) *tripStream {
	entry := h.trips[id]
	if entry == nil {
		entry = &tripStream{gate: make(chan struct{}, 1), subscribers: make(map[*subscriber]struct{})}
		h.trips[id] = entry
	}
	return entry
}

func (h *Hub) removeTrip(id uuid.UUID, entry *tripStream) {
	if entry.writers == 0 && len(entry.subscribers) == 0 && h.trips[id] == entry {
		delete(h.trips, id)
	}
}
