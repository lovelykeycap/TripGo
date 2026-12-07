package positionstream_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	domaintrip "github.com/lovelykeycap/TripGo/internal/domain/trip"
	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/middleware"
	"github.com/lovelykeycap/TripGo/internal/grpc/trip/watchpositions"
	"github.com/lovelykeycap/TripGo/internal/infra/positionstream"
	"github.com/lovelykeycap/TripGo/internal/usecase/trip/positions/watch"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestWatchPositionsFanoutAndClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	hub := positionstream.New(2)
	client, server := startWatchServer(t, hub, time.Second, nil)
	tripID := uuid.New()
	firstCtx, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()
	first := openWatch(t, firstCtx, client, tripID)
	second := openWatch(t, ctx, client, tripID)

	hub.Publish(domaintrip.Position{ID: 1, TripID: tripID})
	receivePosition(t, first, 1)
	receivePosition(t, second, 1)
	cancelFirst()
	if _, err := first.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("canceled subscription returned %v", err)
	}

	hub.Publish(domaintrip.Position{ID: 2, TripID: tripID})
	hub.Finish(tripID)
	receivePosition(t, second, 2)
	if _, err := second.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("finished subscription returned %v", err)
	}
	remaining := openWatch(t, ctx, client, uuid.New())
	hub.Close()
	drained := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(drained)
	}()
	if _, err := remaining.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("subscription during shutdown returned %v", err)
	}
	waitFor(t, ctx, drained)
}

func TestWatchPositionsReleasesBlockedSender(t *testing.T) {
	for _, tt := range []struct {
		name      string
		timeout   time.Duration
		overflows bool
	}{
		{name: "full buffer", timeout: 5 * time.Second, overflows: true},
		{name: "write timeout", timeout: 400 * time.Millisecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			hub := positionstream.New(1)
			observer := &slowObserver{started: make(chan struct{}, 4), sent: make(chan error, 4), handled: make(chan error, 1)}
			client, _ := startWatchServer(t, hub, tt.timeout, observer)
			tripID := uuid.New()
			slow := openWatch(t, metadata.AppendToOutgoingContext(ctx, "test-slow-stream", "yes"), client, tripID)
			fast := openWatch(t, ctx, client, tripID)

			hub.Publish(domaintrip.Position{ID: 1, TripID: tripID})
			waitFor(t, ctx, observer.started)
			if err := waitFor(t, ctx, observer.sent); err != nil {
				t.Fatalf("first write failed: %v", err)
			}
			receivePosition(t, fast, 1)
			hub.Publish(domaintrip.Position{ID: 2, TripID: tripID})
			waitFor(t, ctx, observer.started)
			receivePosition(t, fast, 2)
			if tt.overflows {
				hub.Publish(domaintrip.Position{ID: 3, TripID: tripID})
				receivePosition(t, fast, 3)
				hub.Publish(domaintrip.Position{ID: 4, TripID: tripID})
				receivePosition(t, fast, 4)
			}
			if err := waitFor(t, ctx, observer.handled); !errors.Is(err, watch.ErrSlowSubscriber) {
				t.Fatalf("slow handler returned %v", err)
			}
			if err := waitFor(t, ctx, observer.sent); err == nil {
				t.Fatal("transport did not cancel the blocked write")
			}
			for {
				if _, err := slow.Recv(); err != nil {
					if status.Code(err) != codes.ResourceExhausted {
						t.Fatalf("slow subscription returned %v", err)
					}
					break
				}
			}
			hub.Publish(domaintrip.Position{ID: 5, TripID: tripID})
			receivePosition(t, fast, 5)
		})
	}
}

type slowObserver struct {
	started chan struct{}
	sent    chan error
	handled chan error
}

type watchService struct {
	tripv1.UnimplementedTripServiceServer
	handler  *watchpositions.Handler
	observer *slowObserver
}

func (s *watchService) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer) error {
	if s.observer == nil || len(metadata.ValueFromIncomingContext(stream.Context(), "test-slow-stream")) == 0 {
		return s.handler.Handle(req, stream)
	}
	err := s.handler.Handle(req, slowStream{TripService_WatchTripPositionsServer: stream, observer: s.observer})
	s.observer.handled <- err
	return err
}

type slowStream struct {
	tripv1.TripService_WatchTripPositionsServer
	observer *slowObserver
}

func (s slowStream) Send(position *tripv1.Position) error {
	s.observer.started <- struct{}{}
	position.TripId = strings.Repeat("x", 256<<10)
	err := s.TripService_WatchTripPositionsServer.Send(position)
	s.observer.sent <- err
	return err
}

func startWatchServer(t *testing.T, hub *positionstream.Hub, writeTimeout time.Duration, observe *slowObserver) (tripv1.TripServiceClient, *grpc.Server) {
	t.Helper()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	interceptors, err := middleware.New(logger, tracenoop.NewTracerProvider().Tracer("test"), metricnoop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.StreamInterceptor(interceptors.Stream))
	tripv1.RegisterTripServiceServer(server, &watchService{handler: watchpositions.New(hub, writeTimeout), observer: observe})
	listener := bufconn.Listen(1 << 20)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		hub.Close()
		server.Stop()
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///trip",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStaticStreamWindowSize(64<<10),
		grpc.WithStaticConnWindowSize(1<<20),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return tripv1.NewTripServiceClient(conn), server
}

func openWatch(t *testing.T, ctx context.Context, client tripv1.TripServiceClient, tripID uuid.UUID) tripv1.TripService_WatchTripPositionsClient {
	t.Helper()
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Header(); err != nil {
		t.Fatal(err)
	}
	return stream
}

func receivePosition(t *testing.T, stream tripv1.TripService_WatchTripPositionsClient, want int64) {
	t.Helper()
	got, err := stream.Recv()
	if err != nil || got.GetId() != want {
		t.Fatalf("receive position = %v, %v; want position %d", got, err, want)
	}
}

func waitFor[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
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
