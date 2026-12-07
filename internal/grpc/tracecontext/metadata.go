package tracecontext

import (
	"context"

	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc/metadata"
)

func Extract(ctx context.Context) context.Context {
	incoming, _ := metadata.FromIncomingContext(ctx)
	return propagation.TraceContext{}.Extract(ctx, metadataCarrier{MD: incoming})
}

func Inject(ctx context.Context) context.Context {
	outgoing, _ := metadata.FromOutgoingContext(ctx)
	if outgoing == nil {
		outgoing = metadata.MD{}
	}
	propagation.TraceContext{}.Inject(ctx, metadataCarrier{MD: outgoing})
	return metadata.NewOutgoingContext(ctx, outgoing)
}

type metadataCarrier struct {
	metadata.MD
}

func (m metadataCarrier) Get(key string) string {
	for _, value := range m.MD.Get(key) {
		return value
	}
	return ""
}

func (m metadataCarrier) Set(key, value string) {
	m.MD.Set(key, value)
}

func (m metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(m.MD))
	for key := range m.MD {
		keys = append(keys, key)
	}
	return keys
}
