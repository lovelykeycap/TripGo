package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/lovelykeycap/TripGo/internal/infra/kafka"
	"github.com/lovelykeycap/TripGo/internal/infra/retry"
)

type Settings struct {
	Brokers       []string
	Topic         string
	DLQ           string
	Group         string
	Workers       int
	Publish       kafka.PublishSettings
	CommitTimeout time.Duration
	FetchMaxWait  time.Duration
	LagTimeout    time.Duration
}

type Consumer struct {
	client   *kgo.Client
	creator  tripCreator
	producer producer
	publish  brokerStep
	commit   brokerStep
	backoff  retry.Policy
	tracer   trace.Tracer
	consumed metric.Int64Counter
	lagGauge metric.Registration
	logger   *slog.Logger
	topic    string
	dlq      string

	pollCtx  context.Context
	stopPoll context.CancelFunc
	fetchCtx context.Context
	wakePoll context.CancelFunc
	stopWork context.CancelFunc
	done     chan struct{}
	slots    chan struct{}

	mu         sync.Mutex
	offsetsMu  sync.RWMutex
	partitions map[int32]*partitionWorker
	workers    sync.WaitGroup
}

func New(ctx context.Context, cfg Settings, creator tripCreator, sender producer, tracer trace.Tracer, meter metric.Meter, logger *slog.Logger) (*Consumer, error) {
	if cfg.Workers <= 0 {
		return nil, errors.New("command consumer needs at least one worker")
	}
	consumed, err := meter.Int64Counter("tripgo.commands.consumed", metric.WithUnit("{command}"))
	if err != nil {
		return nil, fmt.Errorf("create commands consumed counter: %w", err)
	}
	publish, err := newBrokerStep("kafka.publish", cfg.Publish.Timeout, cfg.Publish.Retry, logger, meter)
	if err != nil {
		return nil, err
	}
	commit, err := newBrokerStep("kafka.commit", cfg.CommitTimeout, cfg.Publish.Retry, logger, meter)
	if err != nil {
		return nil, err
	}
	pollCtx, stopPoll := context.WithCancel(context.WithoutCancel(ctx))
	fetchCtx, wakePoll := context.WithCancel(pollCtx)
	workCtx, stopWork := context.WithCancel(context.WithoutCancel(ctx))
	c := &Consumer{
		creator: creator, producer: sender, publish: publish, commit: commit, backoff: cfg.Publish.Retry,
		tracer: tracer, consumed: consumed, logger: logger, topic: cfg.Topic, dlq: cfg.DLQ,
		pollCtx: pollCtx, stopPoll: stopPoll, fetchCtx: fetchCtx, wakePoll: wakePoll,
		stopWork: stopWork, done: make(chan struct{}),
		slots: make(chan struct{}, cfg.Workers), partitions: make(map[int32]*partitionWorker),
	}
	c.client, err = kgo.NewClient(
		kgo.WithContext(workCtx),
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.DialTimeout(cfg.CommitTimeout),
		kgo.RequestRetries(0),
		kgo.FetchMaxWait(cfg.FetchMaxWait),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
			c.assign(workCtx, assigned[c.topic])
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, client *kgo.Client, revoked map[string][]int32) {
			c.release(client, revoked[c.topic], false)
		}),
		kgo.OnPartitionsLost(func(_ context.Context, client *kgo.Client, lost map[string][]int32) {
			c.release(client, lost[c.topic], true)
		}),
	)
	if err != nil {
		stopPoll()
		stopWork()
		return nil, fmt.Errorf("create Kafka command consumer: %w", err)
	}
	c.lagGauge, err = registerLagGauge(meter, kadm.NewClient(c.client), cfg, logger)
	if err != nil {
		stopPoll()
		stopWork()
		c.client.CloseAllowingRebalance()
		return nil, err
	}
	return c, nil
}

func (c *Consumer) Run() {
	defer close(c.done)
	defer c.stopWork()
	const maxPollRecords = 64
	for c.pollCtx.Err() == nil {
		fetches := c.client.PollRecords(c.fetchCtx, maxPollRecords)
		if len(fetches) > 0 && !fetches.IsClientClosed() && c.pollCtx.Err() == nil {
			fetches.EachError(func(topic string, partition int32, err error) {
				if errors.Is(err, context.Canceled) && c.fetchCtx.Err() != nil {
					return
				}
				c.logger.WarnContext(c.pollCtx, "fetch trip commands", "topic", topic, "partition", partition, "error", err)
			})
			fetches.EachPartition(c.dispatch)
			if c.fetchCtx.Err() != nil {
				c.rewindPartitions()
			}
		}
		c.client.AllowRebalance()
		if fetches.IsClientClosed() {
			break
		}
	}
	c.stopPolling()
	c.workers.Wait()
	if err := c.lagGauge.Unregister(); err != nil {
		c.logger.Warn("unregister Kafka consumer lag gauge", "error", err)
	}
	c.client.Close()
}

func (c *Consumer) rewindPartitions() {
	c.mu.Lock()
	c.fetchCtx, c.wakePoll = context.WithCancel(c.pollCtx)
	offsets := make(map[int32]kgo.EpochOffset)
	for id, worker := range c.partitions {
		if worker.rewind != nil {
			offsets[id] = *worker.rewind
			worker.rewind = nil
		}
	}
	c.mu.Unlock()
	if len(offsets) == 0 {
		return
	}
	c.offsetsMu.Lock()
	c.client.SetOffsets(map[string]map[int32]kgo.EpochOffset{c.topic: offsets})
	c.offsetsMu.Unlock()
	c.client.ResumeFetchPartitions(map[string][]int32{c.topic: slices.Collect(maps.Keys(offsets))})
}

func (c *Consumer) Stop(ctx context.Context) error {
	c.stopPolling()
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		c.stopWork()
		return fmt.Errorf("stop Kafka command consumer: %w", ctx.Err())
	}
}

func (c *Consumer) stopPolling() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopPoll()
}

func (c *Consumer) dispatch(partition kgo.FetchTopicPartition) {
	if len(partition.Records) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pollCtx.Err() != nil {
		return
	}
	worker := c.partitions[partition.Partition]
	c.client.PauseFetchPartitions(map[string][]int32{partition.Topic: {partition.Partition}})
	worker.records <- partition.Records
}
