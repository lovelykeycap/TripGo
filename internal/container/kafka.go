package container

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/lovelykeycap/TripGo/internal/config"
	"github.com/lovelykeycap/TripGo/internal/consumer/tripcommands"
	"github.com/lovelykeycap/TripGo/internal/infra/kafka"
	"github.com/lovelykeycap/TripGo/internal/infra/postgres"
	"github.com/lovelykeycap/TripGo/internal/infra/postgres/telemetry"
	"github.com/lovelykeycap/TripGo/internal/infra/retry"
	outboxrepo "github.com/lovelykeycap/TripGo/internal/repository/outbox"
	tripcreate "github.com/lovelykeycap/TripGo/internal/usecase/trip/create"
	"github.com/lovelykeycap/TripGo/internal/worker/outbox"
)

func newKafka(
	ctx context.Context,
	cfg config.Config,
	policy retry.Policy,
	createTrip *tripcreate.Usecase,
	repo *outboxrepo.Repository,
	manager *postgres.TxManager,
	providers *telemetry.Providers,
	logger *slog.Logger,
) (*kafka.Producer, *outbox.Publisher, *tripcommands.Consumer, error) {
	const kafkaScope = "github.com/lovelykeycap/TripGo/internal/infra/kafka"
	kafkaMeter := providers.MeterProvider.Meter(kafkaScope)
	publish := kafka.PublishSettings{Timeout: cfg.BrokerPublishTimeout, Retry: policy}
	producer, err := kafka.NewProducer(cfg.BrokerBrokers, publish, providers.TracerProvider.Tracer(kafkaScope), kafkaMeter)
	if err != nil {
		return nil, nil, nil, err
	}
	publisher, err := kafka.NewPublisher(publish, producer.Send, logger, kafkaMeter)
	if err != nil {
		return nil, nil, nil, errors.Join(err, closeKafkaProducer(ctx, producer, cfg.ShutdownTimeout))
	}
	tripEvents, err := kafka.NewTripEvents(publisher, cfg.TripEventsTopic, kafkaMeter)
	if err != nil {
		return nil, nil, nil, errors.Join(err, closeKafkaProducer(ctx, producer, cfg.ShutdownTimeout))
	}
	const outboxScope = "github.com/lovelykeycap/TripGo/internal/worker/outbox"
	worker, err := outbox.New(repo, manager, tripEvents, outbox.Settings{
		BatchSize: int(cfg.OutboxBatchSize), PollInterval: cfg.OutboxPollInterval, Retry: policy,
	}, logger, providers.MeterProvider.Meter(outboxScope))
	if err != nil {
		return nil, nil, nil, errors.Join(err, closeKafkaProducer(ctx, producer, cfg.ShutdownTimeout))
	}
	const commandScope = "github.com/lovelykeycap/TripGo/internal/consumer/tripcommands"
	commands, err := tripcommands.New(ctx, tripcommands.Settings{
		Brokers: cfg.BrokerBrokers, Topic: cfg.TripCommandsTopic, DLQ: cfg.TripCommandsDLQTopic,
		Group: cfg.ConsumerGroup, Workers: int(cfg.ConsumerWorkers), CommitTimeout: cfg.BrokerCommitTimeout,
		FetchMaxWait: cfg.BrokerFetchMaxWait, LagTimeout: cfg.BrokerLagTimeout, Publish: publish,
	}, createTrip, producer, providers.TracerProvider.Tracer(commandScope), providers.MeterProvider.Meter(commandScope), logger)
	if err != nil {
		return nil, nil, nil, errors.Join(err, closeKafkaProducer(ctx, producer, cfg.ShutdownTimeout))
	}
	return producer, worker, commands, nil
}

func closeKafkaProducer(ctx context.Context, producer *kafka.Producer, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	return producer.Close(ctx)
}
