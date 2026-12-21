package tripcommands

import (
	"context"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/lovelykeycap/TripGo/internal/infra/kafka"
)

type partitionWorker struct {
	records     chan []*kgo.Record
	done        chan struct{}
	stopPolling context.CancelFunc
	stopWork    context.CancelFunc
	rewind      *kgo.EpochOffset
}

type delivery struct {
	position  kgo.EpochOffset
	failures  int
	processed bool
	dlq       *kgo.Record
	reason    string
}

func (c *Consumer) assign(ctx context.Context, partitions []int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pollCtx.Err() != nil {
		return
	}
	for _, id := range partitions {
		if _, ok := c.partitions[id]; ok {
			continue
		}
		workerCtx, cancel := context.WithCancel(ctx)
		active, stop := context.WithCancel(c.pollCtx)
		worker := &partitionWorker{
			records: make(chan []*kgo.Record, 1), done: make(chan struct{}), stopPolling: stop, stopWork: cancel,
		}
		c.partitions[id] = worker
		c.workers.Go(func() {
			defer close(worker.done)
			defer cancel()
			defer stop()
			c.runPartition(workerCtx, active, id, worker)
		})
	}
}

func (c *Consumer) release(client *kgo.Client, partitions []int32, lost bool) {
	if len(partitions) == 0 {
		return
	}
	workers := make([]*partitionWorker, 0, len(partitions))
	c.mu.Lock()
	for _, id := range partitions {
		if worker, ok := c.partitions[id]; ok {
			delete(c.partitions, id)
			workers = append(workers, worker)
			worker.stopPolling()
			if lost {
				worker.stopWork()
			}
		}
	}
	c.mu.Unlock()
	for _, worker := range workers {
		<-worker.done
	}
	client.ResumeFetchPartitions(map[string][]int32{c.topic: partitions})
}

func (c *Consumer) runPartition(ctx, active context.Context, id int32, worker *partitionWorker) {
	var pending *delivery
	for {
		var records []*kgo.Record
		select {
		case <-active.Done():
			return
		case records = <-worker.records:
		}
		for _, record := range records {
			if active.Err() != nil {
				return
			}
			offset := kgo.EpochOffset{Epoch: record.LeaderEpoch, Offset: record.Offset}
			if pending == nil || pending.position != offset {
				pending = &delivery{position: offset}
			}
			if err := c.handleRecord(ctx, active, record, pending); err != nil {
				if !c.scheduleRedelivery(active, worker, record, pending, err) {
					return
				}
				break
			}
			pending = nil
		}
		if pending == nil {
			c.client.ResumeFetchPartitions(map[string][]int32{c.topic: {id}})
		}
	}
}

func (c *Consumer) scheduleRedelivery(active context.Context, worker *partitionWorker, record *kgo.Record, pending *delivery, err error) bool {
	if active.Err() != nil {
		return false
	}
	if !kafka.BrokerRetry(err).Retry {
		c.logger.ErrorContext(active, "trip command partition paused until reassignment",
			"topic", record.Topic, "partition", record.Partition, "offset", record.Offset, "error", err)
		return false
	}
	delay := c.backoff.Delay(c.backoff.MaxAttempts - 1 + pending.failures)
	pending.failures++
	c.logger.WarnContext(active, "scheduling trip command redelivery", "topic", record.Topic,
		"partition", record.Partition, "offset", record.Offset, "delay", delay, "error", err)
	select {
	case <-active.Done():
		return false
	case <-time.After(delay):
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if active.Err() != nil {
		return false
	}
	worker.rewind = &pending.position
	c.wakePoll()
	return true
}

func (c *Consumer) handleRecord(ctx, active context.Context, record *kgo.Record, pending *delivery) error {
	if !pending.processed {
		if err := c.process(ctx, active, record, pending); err != nil {
			return err
		}
		pending.processed = true
	}
	return c.runBrokerStep(ctx, active, c.commit, func(ctx context.Context) error {
		c.offsetsMu.RLock()
		defer c.offsetsMu.RUnlock()
		return c.client.CommitRecords(ctx, record)
	})
}

func (c *Consumer) takeSlot(ctx context.Context, stopped <-chan struct{}) bool {
	select {
	case <-ctx.Done():
		return false
	case <-stopped:
		return false
	case c.slots <- struct{}{}:
	}
	select {
	case <-ctx.Done():
	case <-stopped:
	default:
		return true
	}
	<-c.slots
	return false
}
