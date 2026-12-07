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

func (c *Consumer) process(ctx context.Context, stopped <-chan struct{}, record *kgo.Record) bool {
	if !c.takeSlot(ctx, c.pollCtx.Done(), stopped) {
		return false
	}
	ctx = kafka.ExtractTraceContext(ctx, record)
	ctx, span := c.tracer.Start(ctx, "consume",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("messaging.system", "kafka"), attribute.String("messaging.destination.name", record.Topic)),
	)
	defer span.End()

	result, reason, err := c.createTrip(ctx, record.Value)
	<-c.slots
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, reason)
		occurredAt := time.Now()
		if !c.runBrokerOperation(ctx, stopped, record, "publish command to DLQ", func() error {
			return c.publisher.Publish(ctx, deadLetter(record, c.dlq, reason, err, occurredAt))
		}) {
			return false
		}
		c.logger.ErrorContext(ctx, "trip command sent to DLQ", "topic", record.Topic, "partition", record.Partition,
			"offset", record.Offset, "dlq_topic", c.dlq, "reason", reason)
		result = "dlq"
	}
	c.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	return true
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
