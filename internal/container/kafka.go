package container

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/lovelykeycap/TripGo/internal/config"
	"github.com/lovelykeycap/TripGo/internal/consumer/tripcommands"
	"github.com/lovelykeycap/TripGo/internal/infra/kafka"
	"github.com/lovelykeycap/TripGo/internal/infra/postgres/telemetry"
	tripcreate "github.com/lovelykeycap/TripGo/internal/usecase/trip/create"
)

func newKafka(ctx context.Context, cfg config.Config, createTrip *tripcreate.Usecase, providers *telemetry.Providers, logger *slog.Logger) (*kafka.Producer, *kafka.TripEvents, *tripcommands.Consumer, error) {
	const kafkaScope = "github.com/lovelykeycap/TripGo/internal/infra/kafka"
	kafkaMeter := providers.MeterProvider.Meter(kafkaScope)
	producer, err := kafka.NewProducer(cfg.BrokerBrokers, cfg.BrokerPublishTimeout, providers.TracerProvider.Tracer(kafkaScope), kafkaMeter)
	if err != nil {
		return nil, nil, nil, err
	}
	tripEvents, err := kafka.NewTripEvents(producer, cfg.TripEventsTopic, kafkaMeter)
	if err != nil {
		return nil, nil, nil, errors.Join(err, closeKafkaProducer(ctx, producer, cfg.ShutdownTimeout))
	}
	const commandScope = "github.com/lovelykeycap/TripGo/internal/consumer/tripcommands"
	commands, err := tripcommands.New(ctx, tripcommands.Settings{
		Brokers: cfg.BrokerBrokers, Topic: cfg.TripCommandsTopic, DLQ: cfg.TripCommandsDLQTopic,
		Group: cfg.ConsumerGroup, Workers: int(cfg.ConsumerWorkers), CommitTimeout: cfg.BrokerCommitTimeout,
		FetchMaxWait: cfg.BrokerFetchMaxWait, LagTimeout: cfg.BrokerLagTimeout,
	}, createTrip, producer, providers.TracerProvider.Tracer(commandScope), providers.MeterProvider.Meter(commandScope), logger)
	if err != nil {
		return nil, nil, nil, errors.Join(err, closeKafkaProducer(ctx, producer, cfg.ShutdownTimeout))
	}
	return producer, tripEvents, commands, nil
}

func closeKafkaProducer(ctx context.Context, producer *kafka.Producer, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	return producer.Close(ctx)
}
