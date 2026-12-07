package tripcommands

import (
	"context"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const brokerRetryDelay = time.Second

type partitionWorker struct {
	records chan []*kgo.Record
	stop    chan struct{}
	done    chan struct{}
	cancel  context.CancelFunc
}

func (c *Consumer) assign(ctx context.Context, client *kgo.Client, partitions []int32) {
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
		worker := &partitionWorker{
			records: make(chan []*kgo.Record, 1), stop: make(chan struct{}), done: make(chan struct{}), cancel: cancel,
		}
		c.partitions[id] = worker
		c.workers.Go(func() {
			defer close(worker.done)
			defer cancel()
			c.runPartition(workerCtx, client, id, worker)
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
			close(worker.stop)
			if lost {
				worker.cancel()
			}
		}
	}
	c.mu.Unlock()
	for _, worker := range workers {
		<-worker.done
	}
	client.ResumeFetchPartitions(map[string][]int32{c.topic: partitions})
}

func (c *Consumer) runPartition(ctx context.Context, client *kgo.Client, id int32, worker *partitionWorker) {
	for {
		select {
		case <-c.pollCtx.Done():
			return
		case <-worker.stop:
			return
		case records := <-worker.records:
			for _, record := range records {
				if !c.handleRecord(ctx, client, worker.stop, record) {
					return
				}
			}
			client.ResumeFetchPartitions(map[string][]int32{c.topic: {id}})
		}
	}
}

func (c *Consumer) handleRecord(ctx context.Context, client *kgo.Client, stopped <-chan struct{}, record *kgo.Record) bool {
	if !c.process(ctx, stopped, record) {
		return false
	}
	return c.runBrokerOperation(ctx, stopped, record, "commit trip command offset", func() error {
		commitCtx, cancel := context.WithTimeout(ctx, c.commitTimeout)
		defer cancel()
		return client.CommitRecords(commitCtx, record)
	})
}

func (c *Consumer) takeSlot(ctx context.Context, pollingDone, stopped <-chan struct{}) bool {
	select {
	case <-ctx.Done():
		return false
	case <-pollingDone:
		return false
	case <-stopped:
		return false
	case c.slots <- struct{}{}:
	}
	select {
	case <-ctx.Done():
	case <-pollingDone:
	case <-stopped:
	default:
		return true
	}
	<-c.slots
	return false
}

func (c *Consumer) runBrokerOperation(ctx context.Context, stopped <-chan struct{}, record *kgo.Record, operation string, run func() error) bool {
	if !c.takeSlot(ctx, nil, nil) {
		return false
	}
	for attempt := 0; ; attempt++ {
		err := run()
		<-c.slots
		if err == nil {
			return true
		}
		if attempt == 0 && ctx.Err() == nil {
			c.logger.ErrorContext(ctx, "trip command Kafka operation failed", "operation", operation,
				"topic", record.Topic, "partition", record.Partition, "offset", record.Offset, "error", err)
		}
		if !c.waitForBrokerRetry(ctx, stopped) || !c.takeSlot(ctx, c.pollCtx.Done(), stopped) {
			return false
		}
	}
}

func (c *Consumer) waitForBrokerRetry(ctx context.Context, stopped <-chan struct{}) bool {
	timer := time.NewTimer(brokerRetryDelay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-c.pollCtx.Done():
	case <-stopped:
	case <-timer.C:
		return true
	}
	return false
}
