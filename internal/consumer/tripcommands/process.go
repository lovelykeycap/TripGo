package tripcommands

import (
	"context"
	"errors"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	"github.com/lovelykeycap/TripGo/internal/infra/kafka"
)

const invalidCommand = "invalid_command"

func (c *Consumer) process(ctx, active context.Context, record *kgo.Record, pending *delivery) error {
	ctx = kafka.ExtractTraceContext(ctx, record)
	ctx, span := c.tracer.Start(ctx, "consume",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("messaging.system", "kafka"), attribute.String("messaging.destination.name", record.Topic)),
	)
	defer span.End()

	var result string
	if pending.dlq == nil {
		if !c.takeSlot(ctx, active.Done()) {
			return context.Canceled
		}
		var err error
		result, pending.reason, err = c.createTrip(ctx, record.Value)
		<-c.slots
		if err != nil {
			span.RecordError(err)
			pending.dlq = deadLetter(record, c.dlq, pending.reason, err, time.Now())
		}
	}
	if pending.dlq != nil {
		span.SetStatus(codes.Error, pending.reason)
		if err := c.runBrokerStep(ctx, active, c.publish, func(ctx context.Context) error {
			return c.producer.Send(ctx, pending.dlq)
		}); err != nil {
			return err
		}
		c.logger.ErrorContext(ctx, "trip command sent to DLQ", "topic", record.Topic, "partition", record.Partition,
			"offset", record.Offset, "dlq_topic", c.dlq, "reason", pending.reason)
		result = "dlq"
	}
	c.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	return nil
}

func (c *Consumer) createTrip(ctx context.Context, body []byte) (result, reason string, err error) {
	id, input, err := decodeCommand(body)
	if err != nil {
		return "", invalidCommand, err
	}
	created, err := c.creator.CreateFromCommand(ctx, id, input)
	if err != nil {
		var validationErr *domaintrip.ValidationError
		switch {
		case errors.As(err, &validationErr):
			return "", invalidCommand, err
		case errors.Is(err, domaintrip.ErrDriverBusy):
			return "", "driver_busy", err
		default:
			return "", "processing_error", err
		}
	}
	if !created {
		return "duplicate", "", nil
	}
	return "ok", "", nil
}
