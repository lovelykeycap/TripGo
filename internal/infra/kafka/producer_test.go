package kafka

import (
	"testing"
	"time"

	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

func TestNewProducerAcceptsSubsecondTimeout(t *testing.T) {
	const timeout = 350 * time.Millisecond
	tracer := tracenoop.NewTracerProvider().Tracer("test")
	meter := metricnoop.NewMeterProvider().Meter("test")
	producer, err := NewProducer([]string{"127.0.0.1:1"}, timeout, tracer, meter)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.client.Close)
	if producer.timeout != timeout {
		t.Fatalf("publish timeout = %s, want %s", producer.timeout, timeout)
	}
}
