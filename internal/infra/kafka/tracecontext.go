package kafka

import (
	"context"
	"slices"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
)

func ExtractTraceContext(ctx context.Context, record *kgo.Record) context.Context {
	return propagation.TraceContext{}.Extract(ctx, recordHeaders{record})
}

func injectTraceContext(ctx context.Context, record *kgo.Record) {
	propagator := propagation.TraceContext{}
	fields := propagator.Fields()
	record.Headers = slices.DeleteFunc(record.Headers, func(header kgo.RecordHeader) bool {
		return slices.Contains(fields, header.Key)
	})
	propagator.Inject(ctx, recordHeaders{record})
}

type recordHeaders struct {
	*kgo.Record
}

func (h recordHeaders) Get(key string) string {
	for i := len(h.Headers) - 1; i >= 0; i-- {
		if h.Headers[i].Key == key {
			return string(h.Headers[i].Value)
		}
	}
	return ""
}

func (h recordHeaders) Set(key, value string) {
	h.Headers = append(h.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func (h recordHeaders) Keys() []string {
	keys := make([]string, 0, len(h.Headers))
	for _, header := range h.Headers {
		keys = append(keys, header.Key)
	}
	return keys
}
