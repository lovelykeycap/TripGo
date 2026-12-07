package push

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pushv1 "github.com/lovelykeycap/TripGo/internal/generated/push/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/tracecontext"
)

type Gateway struct {
	conn     *grpc.ClientConn
	client   pushv1.PushServiceClient
	timeout  time.Duration
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

func New(addr string, timeout time.Duration, tracer trace.Tracer, meter metric.Meter) (*Gateway, error) {
	duration, err := meter.Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create gRPC client duration histogram: %w", err)
	}

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return nil, fmt.Errorf("create Push Service connection: %w", err)
	}
	return &Gateway{
		conn: conn, client: pushv1.NewPushServiceClient(conn), timeout: timeout,
		tracer: tracer, duration: duration,
	}, nil
}

func (g *Gateway) Close() error {
	if err := g.conn.Close(); err != nil {
		return fmt.Errorf("close Push Service connection: %w", err)
	}
	return nil
}

func (g *Gateway) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()

	method := strings.TrimPrefix(pushv1.PushService_SendPush_FullMethodName, "/")
	methodAttr := attribute.String("rpc.method", method)
	ctx, span := g.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("rpc.system", "grpc"), methodAttr))
	defer span.End()

	request := &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	}
	started := time.Now()
	_, err := g.client.SendPush(tracecontext.Inject(ctx), request)
	code := status.Code(err)
	codeAttr := attribute.Int64("rpc.grpc.status_code", int64(code))
	span.SetAttributes(codeAttr)
	g.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(methodAttr, codeAttr))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, code.String())
		return fmt.Errorf("send push request: %w", err)
	}
	return nil
}
