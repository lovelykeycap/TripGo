package kafka

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/lovelykeycap/TripGo/internal/model/outbox"
)

type TripEvents struct {
	publisher *Publisher
	topic     string
	published metric.Int64Counter
}

func NewTripEvents(publisher *Publisher, topic string, meter metric.Meter) (*TripEvents, error) {
	published, err := meter.Int64Counter("tripgo.events.published", metric.WithUnit("{event}"))
	if err != nil {
		return nil, fmt.Errorf("create trip events counter: %w", err)
	}
	return &TripEvents{publisher: publisher, topic: topic, published: published}, nil
}

func (p *TripEvents) Publish(ctx context.Context, event outbox.Event) error {
	err := p.publisher.Publish(ctx, tripEventRecord(p.topic, event))
	result := "ok"
	if err != nil {
		result = "error"
	}
	p.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", event.EventType), attribute.String("result", result)))
	return err
}

func tripEventRecord(topic string, event outbox.Event) *kgo.Record {
	return &kgo.Record{
		Topic: topic,
		Key:   []byte(event.AggregateID.String()),
		Value: event.Payload,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(event.EventType)},
			{Key: "event_id", Value: []byte(event.ID.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
	}
}
