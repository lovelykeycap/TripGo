package grpc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/lovelykeycap/TripGo/internal/generated/trip/v1"
	"github.com/lovelykeycap/TripGo/internal/grpc/middleware"
)

type Server struct {
	addr   string
	server *grpc.Server
	health *health.Server
	logger *slog.Logger
}

func NewServer(addr string, service tripv1.TripServiceServer, interceptors *middleware.Interceptors, logger *slog.Logger) *Server {
	server := grpc.NewServer(
		grpc.UnaryInterceptor(interceptors.Unary),
		grpc.StreamInterceptor(interceptors.Stream),
	)
	tripv1.RegisterTripServiceServer(server, service)

	healthCheck := health.NewServer()
	healthCheck.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthv1.HealthCheckResponse_SERVING)
	healthv1.RegisterHealthServer(server, healthCheck)
	reflection.Register(server)

	return &Server{addr: addr, server: server, health: healthCheck, logger: logger}
}

func (s *Server) ListenAndServe(ctx context.Context) error {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.addr)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return nil
		}
		return fmt.Errorf("listen gRPC: %w", err)
	}

	s.logger.Info("starting gRPC server", "addr", listener.Addr().String())
	if err := s.server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return fmt.Errorf("serve gRPC: %w", err)
	}
	return nil
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.health.Shutdown()
	done := make(chan struct{})
	go func() {
		s.server.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
		s.logger.Info("gRPC server stopped")
		return nil
	case <-ctx.Done():
		s.logger.Warn("forcing gRPC server to stop")
		go s.server.Stop()
		return fmt.Errorf("shutdown gRPC server: %w", ctx.Err())
	}
}
