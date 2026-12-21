package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

type Producer struct {
	client   producerClient
	timeout  time.Duration
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

func NewProducer(brokers []string, cfg PublishSettings, tracer trace.Tracer, meter metric.Meter) (*Producer, error) {
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create Kafka publish duration histogram: %w", err)
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DialTimeout(cfg.Timeout),
		kgo.RecordDeliveryTimeout(max(time.Second, cfg.Timeout)),
		kgo.AllowIdempotentProduceCancellation(),
		kgo.RecordRetries(0),
		kgo.RequestRetries(0),
		kgo.MetadataMinAge(max(10*time.Millisecond, min(cfg.Retry.Initial, 5*time.Second))),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Producer{client: client, timeout: cfg.Timeout, tracer: tracer, duration: duration}, nil
}

func (p *Producer) Send(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	destination := attribute.String("messaging.destination.name", record.Topic)
	ctx, span := p.tracer.Start(ctx, "publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("messaging.system", "kafka"), destination),
	)
	defer span.End()
	attempt := *record
	attempt.Headers = slices.Clone(record.Headers)
	injectTraceContext(ctx, &attempt)

	started := time.Now()
	err := p.awaitPublish(ctx, &attempt)
	p.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(destination))
	if err != nil {
		if errors.Is(err, kerr.NotLeaderForPartition) || errors.Is(err, kerr.LeaderNotAvailable) || errors.Is(err, kerr.UnknownTopicOrPartition) {
			p.client.ForceMetadataRefresh()
		}
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish Kafka record")
	}
	return err
}

func (p *Producer) awaitPublish(ctx context.Context, record *kgo.Record) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("publish to %s: %w", record.Topic, err)
	}
	ack := make(chan error, 1)
	p.client.TryProduce(ctx, record, func(_ *kgo.Record, err error) { ack <- err })
	var err error
	select {
	case err = <-ack:
	case <-ctx.Done():
		err = ctx.Err()
	}
	if err != nil {
		return fmt.Errorf("publish to %s: %w", record.Topic, err)
	}
	return nil
}

func (p *Producer) Close(ctx context.Context) error {
	closed := make(chan struct{})
	go func() {
		p.client.Close()
		close(closed)
	}()
	select {
	case <-closed:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("close Kafka producer: %w", ctx.Err())
	}
}
