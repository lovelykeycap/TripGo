package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/lovelykeycap/TripGo/internal/config"
	"github.com/lovelykeycap/TripGo/internal/consumer/tripcommands"
	"github.com/lovelykeycap/TripGo/internal/gateway/push"
	grpctransport "github.com/lovelykeycap/TripGo/internal/grpc"
	grpcmiddleware "github.com/lovelykeycap/TripGo/internal/grpc/middleware"
	grpctrip "github.com/lovelykeycap/TripGo/internal/grpc/trip"
	grpcaddposition "github.com/lovelykeycap/TripGo/internal/grpc/trip/addposition"
	grpccreate "github.com/lovelykeycap/TripGo/internal/grpc/trip/create"
	grpcfinish "github.com/lovelykeycap/TripGo/internal/grpc/trip/finish"
	grpcget "github.com/lovelykeycap/TripGo/internal/grpc/trip/get"
	grpclistpositions "github.com/lovelykeycap/TripGo/internal/grpc/trip/listpositions"
	grpcwatchpositions "github.com/lovelykeycap/TripGo/internal/grpc/trip/watchpositions"
	httptransport "github.com/lovelykeycap/TripGo/internal/http"
	"github.com/lovelykeycap/TripGo/internal/http/health"
	"github.com/lovelykeycap/TripGo/internal/http/middleware"
	"github.com/lovelykeycap/TripGo/internal/http/ready"
	"github.com/lovelykeycap/TripGo/internal/http/response"
	"github.com/lovelykeycap/TripGo/internal/http/trip/create"
	"github.com/lovelykeycap/TripGo/internal/http/trip/finish"
	"github.com/lovelykeycap/TripGo/internal/http/trip/get"
	positioncreate "github.com/lovelykeycap/TripGo/internal/http/trip/positions/create"
	positionlist "github.com/lovelykeycap/TripGo/internal/http/trip/positions/list"
	"github.com/lovelykeycap/TripGo/internal/infra/kafka"
	"github.com/lovelykeycap/TripGo/internal/infra/positionstream"
	"github.com/lovelykeycap/TripGo/internal/infra/postgres"
	"github.com/lovelykeycap/TripGo/internal/infra/postgres/telemetry"
	"github.com/lovelykeycap/TripGo/internal/infra/ratelimit"
	"github.com/lovelykeycap/TripGo/internal/infra/retry"
	"github.com/lovelykeycap/TripGo/internal/infra/telemetry/tripmetrics"
	outboxrepo "github.com/lovelykeycap/TripGo/internal/repository/outbox"
	"github.com/lovelykeycap/TripGo/internal/repository/processedcommand"
	triprepository "github.com/lovelykeycap/TripGo/internal/repository/trip"
	"github.com/lovelykeycap/TripGo/internal/repository/triphistory"
	"github.com/lovelykeycap/TripGo/internal/repository/tripposition"
	tripcreate "github.com/lovelykeycap/TripGo/internal/usecase/trip/create"
	tripfinish "github.com/lovelykeycap/TripGo/internal/usecase/trip/finish"
	tripget "github.com/lovelykeycap/TripGo/internal/usecase/trip/get"
	createposition "github.com/lovelykeycap/TripGo/internal/usecase/trip/positions/create"
	listposition "github.com/lovelykeycap/TripGo/internal/usecase/trip/positions/list"
	watchposition "github.com/lovelykeycap/TripGo/internal/usecase/trip/positions/watch"
	"github.com/lovelykeycap/TripGo/internal/worker/outbox"
	"github.com/lovelykeycap/TripGo/internal/worker/positions"
)

type Container struct {
	server          *http.Server
	grpcServer      *grpctransport.Server
	pool            *pgxpool.Pool
	logger          *slog.Logger
	shutdownTimeout time.Duration
	telemetry       *telemetry.Providers
	positions       positionRuntime
	kafkaProducer   *kafka.Producer
	outbox          *outbox.Publisher
	tripCommands    *tripcommands.Consumer
	positionStreams *positionstream.Hub
}

func New(rootCtx context.Context, cfg config.Config, logger *slog.Logger) (*Container, error) {
	providers, err := telemetry.New(rootCtx, cfg.ShutdownTimeout, logger)
	if err != nil {
		return nil, fmt.Errorf("initialize telemetry: %w", err)
	}

	traceProvider := providers.TracerProvider
	const grpcScope = "github.com/lovelykeycap/TripGo/internal/grpc/middleware"
	grpcInterceptors, err := grpcmiddleware.New(logger, traceProvider.Tracer(grpcScope), providers.MeterProvider.Meter(grpcScope))
	if err != nil {
		return nil, errors.Join(err, shutdownTelemetry(rootCtx, providers, cfg.ShutdownTimeout))
	}

	positionQueue := positions.NewQueue(int(cfg.PositionQueueSize))
	const positionScope = "github.com/lovelykeycap/TripGo/internal/worker/positions"
	positionMetrics, err := positions.NewMetrics(providers.MeterProvider.Meter(positionScope), positionQueue)
	if err != nil {
		return nil, errors.Join(
			fmt.Errorf("initialize position metrics: %w", err),
			shutdownTelemetry(rootCtx, providers, cfg.ShutdownTimeout),
		)
	}
	positionTracer := traceProvider.Tracer(positionScope)

	httpMeter := providers.MeterProvider.Meter("github.com/lovelykeycap/TripGo/internal/http/middleware")
	metricsMiddleware, err := middleware.Metrics(httpMeter)
	if err != nil {
		return nil, errors.Join(
			fmt.Errorf("initialize HTTP metrics: %w", err),
			shutdownTelemetry(rootCtx, providers, cfg.ShutdownTimeout),
		)
	}

	pool, err := postgres.NewPool(rootCtx, cfg, traceProvider, providers.MeterProvider)
	if err != nil {
		if err := shutdownTelemetry(rootCtx, providers, cfg.ShutdownTimeout); err != nil {
			logger.Error("shutdown telemetry", "error", err)
		}
		return nil, fmt.Errorf("initialize PostgreSQL: %w", err)
	}
	logger.Info("PostgreSQL connection established")

	readiness := postgres.NewReadinessChecker(pool, cfg.DatabaseQueryTimeout)

	tripRepo := triprepository.New(pool, cfg.DatabaseQueryTimeout)
	historyRepo := triphistory.New(pool, cfg.DatabaseQueryTimeout)
	commandRepo := processedcommand.New(cfg.DatabaseQueryTimeout)
	positionRepo := tripposition.New(pool, cfg.DatabaseQueryTimeout)
	outboxRepo := outboxrepo.New(pool, cfg.DatabaseQueryTimeout)
	txManager := postgres.NewTxManager(pool, cfg.DatabaseQueryTimeout)
	outboxTx := postgres.NewTxManager(pool, cfg.DatabaseQueryTimeout+cfg.BrokerPublishTimeout)

	tripMeter := providers.MeterProvider.Meter("github.com/lovelykeycap/TripGo/internal/infra/telemetry/tripmetrics")
	tripMetrics, err := tripmetrics.New(tripMeter, tripRepo, logger)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("initialize trip metrics: %w", err),
			shutdownPostgresAndTelemetry(rootCtx, pool, providers, cfg.ShutdownTimeout))
	}

	const pushScope = "github.com/lovelykeycap/TripGo/internal/gateway/push"
	retryPolicy := retry.Policy{
		MaxAttempts: int(cfg.PushRetryMaxAttempts),
		Initial:     cfg.PushBackoffInitial,
		Max:         cfg.PushBackoffMax,
		Multiplier:  cfg.PushBackoffMultiplier,
		Jitter:      cfg.PushBackoffJitter,
	}
	limiter := ratelimit.New(cfg.PushRateLimitRPS, cfg.PushRateLimitBurst)
	pushGateway, err := push.New(push.Settings{
		Addr: cfg.PushGRPCAddr, Timeout: cfg.PushRequestTimeout, Retry: retryPolicy,
		Breaker: push.BreakerSettings{
			FailureThreshold: cfg.PushBreakerFailureThreshold,
			OpenTimeout:      cfg.PushBreakerOpenTimeout,
			SuccessThreshold: cfg.PushBreakerSuccessThreshold,
		},
	}, limiter, logger, traceProvider.Tracer(pushScope), providers.MeterProvider.Meter(pushScope))
	if err != nil {
		return nil, errors.Join(fmt.Errorf("initialize push gateway: %w", err),
			shutdownPostgresAndTelemetry(rootCtx, pool, providers, cfg.ShutdownTimeout))
	}

	createTracer := traceProvider.Tracer("github.com/lovelykeycap/TripGo/internal/usecase/trip/create")
	createTrip := tripcreate.New(tripRepo, historyRepo, commandRepo, txManager, createTracer, logger, tripMetrics)
	producer, outboxPublisher, tripCommands, err := newKafka(rootCtx, cfg, retryPolicy, createTrip, outboxRepo, outboxTx, providers, logger)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("initialize Kafka: %w", err), pushGateway.Close(),
			shutdownPostgresAndTelemetry(rootCtx, pool, providers, cfg.ShutdownTimeout))
	}

	getTracer := traceProvider.Tracer("github.com/lovelykeycap/TripGo/internal/usecase/trip/get")
	getTrip := tripget.New(tripRepo, getTracer)
	positionStreams := positionstream.New(int(cfg.WatchPositionsBufferSize))
	finishTracer := traceProvider.Tracer("github.com/lovelykeycap/TripGo/internal/usecase/trip/finish")
	finishTrip := tripfinish.New(tripRepo, historyRepo, txManager, finishTracer, logger, tripMetrics, outboxRepo, positionStreams)
	createPositionTracer := traceProvider.Tracer("github.com/lovelykeycap/TripGo/internal/usecase/trip/positions/create")
	createPosition := createposition.New(tripRepo, positionRepo, txManager, createPositionTracer, tripMetrics, positionQueue, positionStreams, time.Now)
	listPositionsTracer := traceProvider.Tracer("github.com/lovelykeycap/TripGo/internal/usecase/trip/positions/list")
	listPositions := listposition.New(tripRepo, positionRepo, listPositionsTracer)

	grpcService := grpctrip.New(grpctrip.Handlers{
		Create:         grpccreate.New(createTrip),
		Get:            grpcget.New(getTrip),
		Finish:         grpcfinish.New(finishTrip),
		AddPosition:    grpcaddposition.New(createPosition),
		ListPositions:  grpclistpositions.New(listPositions),
		WatchPositions: grpcwatchpositions.New(watchposition.New(tripRepo, positionStreams), cfg.WatchPositionsWriteTimeout),
	})
	grpcServer := grpctransport.NewServer(cfg.GRPCAddr, grpcService, grpcInterceptors, logger)

	responses := response.New(logger)

	createHandler := create.New(createTrip, responses)
	getHandler := get.New(getTrip, responses)
	finishHandler := finish.New(finishTrip, responses)
	healthHandler := health.New(responses)
	readyHandler := ready.New(readiness, responses, logger)

	apiServer := httptransport.NewServer(httptransport.Handlers{
		Create:         createHandler,
		Get:            getHandler,
		Finish:         finishHandler,
		Health:         healthHandler,
		Ready:          readyHandler,
		CreatePosition: positioncreate.New(createPosition, responses),
		ListPositions:  positionlist.New(listPositions, responses),
	})
	middlewares := []func(http.Handler) http.Handler{
		middleware.Recover(logger, responses),
		middleware.Tracing(traceProvider, providers.MeterProvider),
		middleware.Logging(logger),
		metricsMiddleware,
	}
	router := httptransport.NewRouter(apiServer, responses, middlewares)

	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           router,
		ReadTimeout:       cfg.HTTPReadTimeout,
		ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
	}

	container := &Container{
		server:          server,
		grpcServer:      grpcServer,
		pool:            pool,
		logger:          logger,
		shutdownTimeout: cfg.ShutdownTimeout,
		telemetry:       providers,
		kafkaProducer:   producer,
		outbox:          outboxPublisher,
		tripCommands:    tripCommands,
		positionStreams: positionStreams,
		positions: positionRuntime{
			scanner:  positions.NewScanner(tripRepo, positionQueue, cfg.PositionStaleAfter, logger, positionTracer, positionMetrics),
			workers:  positions.NewPool(positionQueue, pushGateway, int(cfg.PositionWorkers), cfg.PushRequestTimeout, logger, positionTracer, positionMetrics),
			interval: cfg.PositionCheckInterval,
			gateway:  pushGateway,
		},
	}

	return container, nil
}

func (a *Container) Run(rootCtx context.Context) error {
	signalCtx, stop := signal.NotifyContext(rootCtx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	const servers = 2
	serverErr := make(chan error, servers)
	stopPositions := a.positions.start(rootCtx)
	stopOutbox := a.outbox.Start(rootCtx)
	go a.tripCommands.Run()

	a.logger.Info("starting HTTP server", "addr", a.server.Addr)

	go func() {
		err := a.server.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- fmt.Errorf("serve HTTP: %w", err)
			return
		}
		serverErr <- nil
	}()
	go func() {
		serverErr <- a.grpcServer.ListenAndServe(signalCtx)
	}()

	var serveErr error
	remaining := servers
	select {
	case serveErr = <-serverErr:
		remaining--
	case <-signalCtx.Done():
	}
	stop()

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(rootCtx), a.shutdownTimeout)
	defer cancel()

	shutdownErr := a.shutdown(shutdownCtx, stopPositions, stopOutbox)
	for range remaining {
		select {
		case err := <-serverErr:
			serveErr = errors.Join(serveErr, err)
		case <-shutdownCtx.Done():
			return errors.Join(serveErr, shutdownErr, fmt.Errorf("wait for servers to stop: %w", shutdownCtx.Err()))
		}
	}

	return errors.Join(serveErr, shutdownErr)
}

func (a *Container) shutdown(ctx context.Context, stopPositions, stopOutbox func(context.Context) error) error {
	a.positionStreams.Close()
	grpcErr := make(chan error, 1)
	go func() {
		grpcErr <- a.grpcServer.Shutdown(ctx)
	}()
	commandsErr := make(chan error, 1)
	go func() {
		commandsErr <- a.tripCommands.Stop(ctx)
	}()
	httpErr := a.shutdownHTTP(ctx)
	grpcShutdownErr := <-grpcErr

	outboxErr := make(chan error, 1)
	go func() {
		outboxErr <- stopOutbox(ctx)
	}()
	positionsErr := stopPositions(ctx)
	commandsShutdownErr := <-commandsErr
	outboxShutdownErr := <-outboxErr

	kafkaErr := a.kafkaProducer.Close(ctx)
	telemetryErr := a.telemetry.Shutdown(ctx)
	poolErr := postgres.ClosePool(ctx, a.pool)
	if poolErr == nil {
		a.logger.Info("PostgreSQL pool closed")
	}

	return errors.Join(httpErr, grpcShutdownErr, positionsErr, commandsShutdownErr, outboxShutdownErr, kafkaErr, telemetryErr, poolErr)
}

func (a *Container) shutdownHTTP(ctx context.Context) error {
	a.logger.Info("shutting down HTTP server")

	var shutdownErr error
	if err := a.server.Shutdown(ctx); err != nil {
		shutdownErr = fmt.Errorf("shutdown HTTP server: %w", err)
		a.logger.Warn("forcing HTTP connections to close")

		if err := a.server.Close(); err != nil {
			shutdownErr = errors.Join(shutdownErr, fmt.Errorf("close HTTP server: %w", err))
		} else {
			a.logger.Info("HTTP connections closed")
		}
	} else {
		a.logger.Info("HTTP server stopped")
	}

	return shutdownErr
}
