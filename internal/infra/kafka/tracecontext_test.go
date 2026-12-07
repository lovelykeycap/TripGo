package kafka

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace"
)

func TestKafkaTraceContextReplacesPreviousHeaders(t *testing.T) {
	state, err := trace.ParseTraceState("vendor=value")
	if err != nil {
		t.Fatal(err)
	}
	sent := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled, TraceState: state,
	})
	const key, value = "source", "sender"
	record := &kgo.Record{Headers: []kgo.RecordHeader{
		{Key: "traceparent", Value: []byte("old")},
		{Key: key, Value: []byte(value)},
		{Key: "tracestate", Value: []byte("vendor=old")},
		{Key: "traceparent", Value: []byte("older")},
	}}
	ctx := t.Context()
	injectTraceContext(trace.ContextWithSpanContext(ctx, sent), record)
	if len(record.Headers) != 3 || record.Headers[0].Key != key || string(record.Headers[0].Value) != value {
		t.Fatalf("unexpected headers after injection: %+v", record.Headers)
	}
	got := trace.SpanContextFromContext(ExtractTraceContext(ctx, record))
	if !got.Equal(sent.WithRemote(true)) {
		t.Fatalf("extracted span context = %v, want %v", got, sent.WithRemote(true))
	}

	injectTraceContext(trace.ContextWithSpanContext(ctx, sent.WithTraceState(trace.TraceState{})), record)
	if len(record.Headers) != 2 || (recordHeaders{record}).Get("tracestate") != "" {
		t.Fatalf("headers contain stale tracestate: %+v", record.Headers)
	}
}
