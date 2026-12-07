package grpc

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/middleware"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type waitingTripService struct {
	tripv1.UnimplementedTripServiceServer
	started chan struct{}
	release chan struct{}
}

func (s *waitingTripService) GetTrip(ctx context.Context, _ *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	close(s.started)
	select {
	case <-s.release:
		return &tripv1.Trip{}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type drainListener struct {
	net.Listener
	draining chan struct{}
}

func (l drainListener) Close() error {
	close(l.draining)
	return l.Listener.Close()
}

func TestShutdownWhileRPCIsActive(t *testing.T) {
	for _, tt := range []struct {
		name  string
		force bool
	}{
		{name: "drains active RPC"},
		{name: "cancels RPC after deadline", force: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
			interceptors, err := middleware.New(logger, tracenoop.NewTracerProvider().Tracer("test"), metricnoop.NewMeterProvider().Meter("test"))
			if err != nil {
				t.Fatal(err)
			}
			service := &waitingTripService{started: make(chan struct{}), release: make(chan struct{})}
			server := NewServer("", service, interceptors, logger)
			t.Cleanup(server.server.Stop)

			buffer := bufconn.Listen(1 << 20)
			listener := drainListener{Listener: buffer, draining: make(chan struct{})}
			served := make(chan error, 1)
			go func() { served <- server.server.Serve(listener) }()
			conn, err := grpc.NewClient("passthrough:///trip",
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
					return buffer.DialContext(ctx)
				}),
			)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })

			called := make(chan error, 1)
			go func() {
				_, err := tripv1.NewTripServiceClient(conn).GetTrip(ctx, &tripv1.GetTripRequest{})
				called <- err
			}()
			await(t, ctx, service.started)

			shutdown := make(chan error, 1)
			shutdownCtx := ctx
			if tt.force {
				expired, cancelExpired := context.WithDeadline(ctx, time.Now())
				defer cancelExpired()
				shutdownCtx = expired
			}
			go func() { shutdown <- server.Shutdown(shutdownCtx) }()
			await(t, ctx, listener.draining)

			if tt.force {
				if err := await(t, ctx, shutdown); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("shutdown error = %v, want deadline exceeded", err)
				}
				if err := await(t, ctx, called); err == nil {
					t.Error("forced shutdown let the RPC complete successfully")
				}
			} else {
				close(service.release)
				if err := await(t, ctx, called); err != nil {
					t.Errorf("active RPC failed: %v", err)
				}
				if err := await(t, ctx, shutdown); err != nil {
					t.Errorf("shutdown failed: %v", err)
				}
			}
			if err := await(t, ctx, served); err != nil {
				t.Errorf("serve error = %v", err)
			}
		})
	}
}

func await[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}
