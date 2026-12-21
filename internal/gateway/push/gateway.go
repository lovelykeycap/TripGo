package push

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/lovelykeycap/TripGo/internal/generated/push/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/tracecontext"
	"github.com/lovelykeycap/TripGo/internal/infra/ratelimit"
	"github.com/lovelykeycap/TripGo/internal/infra/retry"
)

const operation = "push"

type Settings struct {
	Addr    string
	Timeout time.Duration
	Retry   retry.Policy
	Breaker BreakerSettings
}

type Gateway struct {
	conn      *grpc.ClientConn
	client    pushv1.PushServiceClient
	timeout   time.Duration
	limiter   *ratelimit.Limiter
	breaker   *breaker
	send      *retry.Operation
	tracer    trace.Tracer
	duration  metric.Float64Histogram
	decisions metric.Int64Counter
}

func New(cfg Settings, limiter *ratelimit.Limiter, logger *slog.Logger, tracer trace.Tracer, meter metric.Meter) (*Gateway, error) {
	duration, err := meter.Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create gRPC client duration histogram: %w", err)
	}
	decisions, err := meter.Int64Counter("tripgo.ratelimit.decisions", metric.WithUnit("{decision}"))
	if err != nil {
		return nil, fmt.Errorf("create rate limit decisions counter: %w", err)
	}
	send, err := retry.NewOperation(operation, cfg.Retry, logger, meter)
	if err != nil {
		return nil, err
	}
	breaker, err := newBreaker(cfg.Breaker, meter)
	if err != nil {
		return nil, err
	}

	conn, err := grpc.NewClient(cfg.Addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableServiceConfig(),
		grpc.WithDisableRetry(),
	)
	if err != nil {
		return nil, fmt.Errorf("create Push Service connection: %w", err)
	}
	return &Gateway{
		conn: conn, client: pushv1.NewPushServiceClient(conn), timeout: cfg.Timeout,
		limiter: limiter, breaker: breaker, send: send, tracer: tracer, duration: duration, decisions: decisions,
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

	request := &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	}
	var generation uint64
	allow := func(ctx context.Context) error {
		var err error
		generation, err = g.breaker.acquire(ctx, g.checkRateLimit)
		return err
	}
	err := g.send.Do(ctx, allow, func(ctx context.Context) (retry.Decision, error) {
		decision, err := g.sendPush(ctx, request)
		if g.breaker.record(ctx, generation, err) != closed {
			return retry.Decision{}, err
		}
		return decision, err
	})
	if err != nil {
		return fmt.Errorf("send push request: %w", err)
	}
	return nil
}

func (g *Gateway) checkRateLimit(ctx context.Context) error {
	err := g.limiter.Allow(ctx)
	result := "allowed"
	if errors.Is(err, ratelimit.ErrThrottled) {
		result = "throttled"
	} else if err != nil {
		return err
	}
	g.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", operation), attribute.String("result", result)))
	return err
}

func (g *Gateway) sendPush(ctx context.Context, request *pushv1.SendPushRequest) (retry.Decision, error) {
	method := strings.TrimPrefix(pushv1.PushService_SendPush_FullMethodName, "/")
	methodAttr := attribute.String("rpc.method", method)
	ctx, span := g.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("rpc.system", "grpc"), methodAttr))
	defer span.End()

	var header, trailer metadata.MD
	started := time.Now()
	_, err := g.client.SendPush(tracecontext.Inject(ctx), request, grpc.Header(&header), grpc.Trailer(&trailer))
	code := status.Code(err)
	codeAttr := attribute.Int64("rpc.grpc.status_code", int64(code))
	span.SetAttributes(codeAttr)
	g.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(methodAttr, codeAttr))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, code.String())
	}
	return grpcRetry(err, header, trailer), err
}
