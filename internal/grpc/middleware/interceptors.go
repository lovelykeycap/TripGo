package middleware

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lovelykeycap/TripGo/internal/grpc/domainerror"
	"github.com/lovelykeycap/TripGo/internal/grpc/tracecontext"
)

type Interceptors struct {
	logger   *slog.Logger
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

func New(logger *slog.Logger, tracer trace.Tracer, meter metric.Meter) (*Interceptors, error) {
	duration, err := meter.Float64Histogram("rpc.server.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create gRPC server duration histogram: %w", err)
	}
	return &Interceptors{logger: logger, tracer: tracer, duration: duration}, nil
}

func (i *Interceptors) Unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (response any, err error) {
	err = i.handle(ctx, info.FullMethod, func(ctx context.Context) error {
		response, err = handler(ctx, req)
		return err
	})
	return response, err
}

func (i *Interceptors) Stream(server any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	return i.handle(stream.Context(), info.FullMethod, func(ctx context.Context) error {
		return handler(server, serverStream{ServerStream: stream, ctx: ctx})
	})
}

func (i *Interceptors) handle(ctx context.Context, method string, handler func(context.Context) error) error {
	ctx = tracecontext.Extract(ctx)
	method = strings.TrimPrefix(method, "/")
	methodAttr := attribute.String("rpc.method", method)
	ctx, span := i.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("rpc.system", "grpc"), methodAttr))
	defer span.End()
	started := time.Now()

	err := invoke(ctx, handler)
	rpcErr := rpcStatus(ctx, err)
	code := status.Code(rpcErr)
	elapsed := time.Since(started)
	codeAttr := attribute.Int64("rpc.grpc.status_code", int64(code))
	span.SetAttributes(codeAttr)
	i.duration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(methodAttr, codeAttr))

	level := slog.LevelInfo
	fields := []any{"method", method, "status", code.String(), "duration_ms", float64(elapsed) / float64(time.Millisecond)}
	if code == grpccodes.Internal {
		level = slog.LevelError
		fields = append(fields, "error", err)
		span.RecordError(err)
		span.SetStatus(codes.Error, code.String())
	}
	i.logger.Log(ctx, level, "gRPC request handled", fields...)
	return rpcErr
}

func rpcStatus(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if grpcStatus, ok := status.FromError(err); ok {
		return grpcStatus.Err()
	}
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return status.FromContextError(ctx.Err()).Err()
	}
	return domainerror.Status(err)
}

func invoke(ctx context.Context, handler func(context.Context) error) (err error) {
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("panic in gRPC handler: %v\n%s", value, debug.Stack())
		}
	}()
	return handler(ctx)
}

type serverStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s serverStream) Context() context.Context {
	return s.ctx
}
