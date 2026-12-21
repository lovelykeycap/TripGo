package push

//go:generate go tool mockgen -destination=mocks_test.go -package=push github.com/lovelykeycap/TripGo/internal/generated/push/v1 PushServiceClient

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pushv1 "github.com/lovelykeycap/TripGo/internal/generated/push/v1"
	"github.com/lovelykeycap/TripGo/internal/infra/ratelimit"
	"github.com/lovelykeycap/TripGo/internal/infra/retry"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestRequestPosition(t *testing.T) {
	const (
		allowed = "allowed"
		retried = "retry"
	)
	unavailable := status.Error(codes.Unavailable, "unavailable")
	invalid := status.Error(codes.InvalidArgument, "invalid")
	for _, tt := range []struct {
		name     string
		burst    int32
		replies  []error
		wantErr  error
		counters map[string]int64
	}{
		{"retry succeeds", 2, []error{unavailable, nil}, nil, map[string]int64{allowed: 2, retried: 1, "success": 1}},
		{"permanent failure", 2, []error{invalid}, invalid, map[string]int64{allowed: 1}},
		{"retry throttled", 1, []error{unavailable}, ratelimit.ErrThrottled, map[string]int64{allowed: 1, "throttled": 1}},
		{"attempts exhausted", 2, []error{unavailable, unavailable}, unavailable, map[string]int64{allowed: 2, retried: 1, "exhausted": 1}},
		{"slow retry", 2, []error{unavailable, context.DeadlineExceeded}, context.DeadlineExceeded, map[string]int64{allowed: 2, retried: 1, "exhausted": 1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var logs bytes.Buffer
				logger := slog.New(slog.NewJSONHandler(&logs, nil))
				cfg := Settings{
					Addr: "passthrough:///push", Timeout: time.Second,
					Retry:   retry.Policy{MaxAttempts: 2, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2},
					Breaker: BreakerSettings{FailureThreshold: 5, OpenTimeout: time.Second, SuccessThreshold: 2},
				}
				gateway, reader := newTestGateway(t, cfg, tt.burst, logger)
				start := time.Now()
				gateway.client = pushClient(t, start.Add(cfg.Timeout), tt.replies)
				err := gateway.RequestPosition(t.Context(), uuid.New(), uuid.New())
				if !errors.Is(err, tt.wantErr) || time.Since(start) > cfg.Timeout {
					t.Fatalf("RequestPosition took %s, error = %v, want %v", time.Since(start), err, tt.wantErr)
				}
				if got := strings.Count(logs.String(), `"level":"WARN"`); got != len(tt.replies)-1 {
					t.Fatalf("unexpected retry logs: %s", logs.String())
				}
				if got := pushCounters(t, reader); !maps.Equal(got, tt.counters) {
					t.Fatalf("counters = %v, want %v", got, tt.counters)
				}
			})
		})
	}
}

func newTestGateway(t *testing.T, cfg Settings, burst int32, logger *slog.Logger) (*Gateway, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	gateway, err := New(cfg, ratelimit.New(1, burst), logger, noop.NewTracerProvider().Tracer("test"), meter)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := gateway.Close(); err != nil {
			t.Error(err)
		}
	})
	return gateway, reader
}

func pushClient(t *testing.T, deadline time.Time, replies []error) pushv1.PushServiceClient {
	t.Helper()
	client := NewMockPushServiceClient(gomock.NewController(t))
	var requestID string
	for _, reply := range replies {
		send := func(ctx context.Context, req *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
			if requestID == "" {
				requestID = req.RequestId
			}
			if req.RequestId == "" || req.RequestId != requestID {
				t.Fatalf("unexpected request_id %q, want %q", req.RequestId, requestID)
			}
			if got, ok := ctx.Deadline(); !ok || !got.Equal(deadline) {
				t.Fatalf("deadline = %v, want %v", got, deadline)
			}
			if errors.Is(reply, context.DeadlineExceeded) {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return &pushv1.SendPushResponse{}, reply
		}
		client.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(send)
	}
	return client
}

func pushCounters(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	counters := make(map[string]int64)
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			var label attribute.Key
			switch m.Name {
			case "tripgo.retry.attempts":
				label = "outcome"
			case "tripgo.ratelimit.decisions":
				label = "result"
			case "tripgo.circuit_breaker.transitions":
				label = "to"
			default:
				continue
			}
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				op, _ := point.Attributes.Value("operation")
				if op.AsString() != "push" {
					t.Fatalf("operation = %q", op.AsString())
				}
				value, _ := point.Attributes.Value(label)
				key := value.AsString()
				if label == "to" {
					from, _ := point.Attributes.Value("from")
					key = from.AsString() + "->" + key
				}
				counters[key] += point.Value
			}
		}
	}
	return counters
}
