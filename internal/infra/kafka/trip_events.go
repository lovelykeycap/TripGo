package kafka

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
)

type TripEvents struct {
	producer  *Producer
	topic     string
	published metric.Int64Counter
}

func NewTripEvents(producer *Producer, topic string, meter metric.Meter) (*TripEvents, error) {
	published, err := meter.Int64Counter("tripgo.events.published", metric.WithUnit("{event}"))
	if err != nil {
		return nil, fmt.Errorf("create trip events counter: %w", err)
	}
	return &TripEvents{producer: producer, topic: topic, published: published}, nil
}

func (p *TripEvents) PublishTripCompleted(ctx context.Context, trip domaintrip.Trip) error {
	record, err := tripCompletedRecord(p.topic, trip, time.Now())
	if err == nil {
		err = p.producer.Publish(ctx, record)
	}
	result := "ok"
	if err != nil {
		result = "error"
	}
	p.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", tripCompletedType), attribute.String("result", result)))
	return err
}
