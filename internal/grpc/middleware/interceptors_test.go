package middleware_test

import (
	"context"
	"io"
	"log/slog"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/lovelykeycap/TripGo/internal/grpc/middleware"
)

func TestUnaryRecoversAndRecordsRPC(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)).Tracer("test")
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	interceptors, err := middleware.New(logger, tracer, meter)
	if err != nil {
		t.Fatal(err)
	}
	const (
		traceID  = "4bf92f3577b34da6a3ce929d0e0e4736"
		parentID = "00f067aa0ba902b7"
		method   = "tripgo.trip.v1.TripService/GetTrip"
	)
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("traceparent", "00-"+traceID+"-"+parentID+"-01"))
	info := &grpc.UnaryServerInfo{FullMethod: "/" + method}
	_, err = interceptors.Unary(ctx, nil, info, func(context.Context, any) (any, error) {
		panic("private database data")
	})
	if rpcStatus := status.Convert(err); rpcStatus.Code() != codes.Internal || rpcStatus.Message() != "internal error" {
		t.Errorf("unexpected RPC status: %v", rpcStatus)
	}
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].SpanKind() != trace.SpanKindServer ||
		spans[0].Parent().SpanID().String() != parentID || spans[0].SpanContext().TraceID().String() != traceID {
		t.Fatalf("server span did not continue the incoming trace: %v", spans)
	}
	var metrics metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &metrics); err != nil {
		t.Fatal(err)
	}
	if len(metrics.ScopeMetrics) != 1 || len(metrics.ScopeMetrics[0].Metrics) != 1 {
		t.Fatalf("unexpected metrics: %v", metrics.ScopeMetrics)
	}
	duration := metrics.ScopeMetrics[0].Metrics[0]
	histogram, ok := duration.Data.(metricdata.Histogram[float64])
	if !ok || duration.Name != "rpc.server.duration" || duration.Unit != "s" || len(histogram.DataPoints) != 1 {
		t.Fatalf("unexpected RPC duration: %v", duration)
	}
	point := histogram.DataPoints[0]
	methodAttr, _ := point.Attributes.Value("rpc.method")
	codeAttr, _ := point.Attributes.Value("rpc.grpc.status_code")
	if point.Count != 1 || methodAttr.AsString() != method || codeAttr.AsInt64() != int64(codes.Internal) {
		t.Errorf("unexpected RPC duration sample: %v", point)
	}
}
