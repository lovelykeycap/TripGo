package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

type Settings struct {
	Brokers       []string
	Topic         string
	DLQ           string
	Group         string
	Workers       int
	CommitTimeout time.Duration
	FetchMaxWait  time.Duration
	LagTimeout    time.Duration
}

type Consumer struct {
	client        *kgo.Client
	creator       tripCreator
	publisher     publisher
	tracer        trace.Tracer
	consumed      metric.Int64Counter
	lagGauge      metric.Registration
	logger        *slog.Logger
	commitTimeout time.Duration
	topic         string
	dlq           string

	pollCtx  context.Context
	stopPoll context.CancelFunc
	stopWork context.CancelFunc
	done     chan struct{}
	slots    chan struct{}

	mu         sync.Mutex
	partitions map[int32]*partitionWorker
	workers    sync.WaitGroup
}

func New(ctx context.Context, cfg Settings, creator tripCreator, publisher publisher, tracer trace.Tracer, meter metric.Meter, logger *slog.Logger) (*Consumer, error) {
	if cfg.Workers <= 0 {
		return nil, errors.New("command consumer needs at least one worker")
	}
	consumed, err := meter.Int64Counter("tripgo.commands.consumed", metric.WithUnit("{command}"))
	if err != nil {
		return nil, fmt.Errorf("create commands consumed counter: %w", err)
	}
	pollCtx, stopPoll := context.WithCancel(context.WithoutCancel(ctx))
	workCtx, stopWork := context.WithCancel(context.WithoutCancel(ctx))
	c := &Consumer{
		creator: creator, publisher: publisher, tracer: tracer, consumed: consumed, logger: logger,
		commitTimeout: cfg.CommitTimeout, topic: cfg.Topic, dlq: cfg.DLQ,
		pollCtx: pollCtx, stopPoll: stopPoll, stopWork: stopWork, done: make(chan struct{}),
		slots: make(chan struct{}, cfg.Workers), partitions: make(map[int32]*partitionWorker),
	}
	c.client, err = kgo.NewClient(
		kgo.WithContext(workCtx),
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.DialTimeout(cfg.CommitTimeout),
		kgo.FetchMaxWait(cfg.FetchMaxWait),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(func(_ context.Context, client *kgo.Client, assigned map[string][]int32) {
			c.assign(workCtx, client, assigned[c.topic])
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
		fetches := c.client.PollRecords(c.pollCtx, maxPollRecords)
		if !fetches.IsClientClosed() && c.pollCtx.Err() == nil {
			fetches.EachError(func(topic string, partition int32, err error) {
				c.logger.WarnContext(c.pollCtx, "fetch trip commands", "topic", topic, "partition", partition, "error", err)
			})
			fetches.EachPartition(c.dispatch)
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
