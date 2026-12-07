package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"go.opentelemetry.io/otel/metric"
)

func registerLagGauge(meter metric.Meter, admin *kadm.Client, cfg Settings, logger *slog.Logger) (metric.Registration, error) {
	gauge, err := meter.Int64ObservableGauge("tripgo.consumer.lag",
		metric.WithUnit("{message}"),
		metric.WithDescription("Total lag of the command consumer group"),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka consumer lag gauge: %w", err)
	}
	registration, err := meter.RegisterCallback(func(ctx context.Context, observer metric.Observer) error {
		queryCtx, cancel := context.WithTimeout(ctx, cfg.LagTimeout)
		defer cancel()
		lag, err := groupLag(queryCtx, admin, cfg.Group, cfg.Topic)
		if err != nil {
			logger.WarnContext(ctx, "collect Kafka consumer lag", "group", cfg.Group, "topic", cfg.Topic, "error", err)
			return nil
		}
		observer.ObserveInt64(gauge, lag)
		return nil
	}, gauge)
	if err != nil {
		return nil, fmt.Errorf("register Kafka consumer lag callback: %w", err)
	}
	return registration, nil
}

func groupLag(ctx context.Context, admin *kadm.Client, group, topic string) (int64, error) {
	commits, err := admin.FetchOffsets(ctx, group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return 0, fmt.Errorf("fetch committed offsets: %w", err)
	}
	starts, err := admin.ListStartOffsets(ctx, topic)
	if err != nil {
		return 0, fmt.Errorf("list start offsets: %w", err)
	}
	ends, err := admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return 0, fmt.Errorf("list end offsets: %w", err)
	}
	if len(ends[topic]) == 0 {
		return 0, fmt.Errorf("no end offsets for topic %q", topic)
	}

	var lag int64
	for partition, end := range ends[topic] {
		if end.Err != nil {
			return 0, fmt.Errorf("read partition %d end offset: %w", partition, end.Err)
		}
		start, ok := starts[topic][partition]
		if !ok {
			return 0, fmt.Errorf("no start offset for partition %d", partition)
		}
		if start.Err != nil {
			return 0, fmt.Errorf("read partition %d start offset: %w", partition, start.Err)
		}
		commit := commits[topic][partition]
		if commit.Err != nil {
			return 0, fmt.Errorf("read partition %d committed offset: %w", partition, commit.Err)
		}
		lag += max(0, end.Offset-max(start.Offset, commit.At))
	}
	return lag, nil
}
