package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/lovelykeycap/TripGo/internal/infra/retry"
	model "github.com/lovelykeycap/TripGo/internal/model/outbox"
)

type Settings struct {
	PollInterval time.Duration
	BatchSize    int
	Retry        retry.Policy
}

type Publisher struct {
	repo      repository
	txManager txManager
	events    eventPublisher
	cfg       Settings
	logger    *slog.Logger
	metrics   *metrics
}

func New(repo repository, manager txManager, events eventPublisher, cfg Settings, logger *slog.Logger, meter metric.Meter) (*Publisher, error) {
	m, err := newMetrics(meter)
	if err != nil {
		return nil, err
	}
	return &Publisher{repo: repo, txManager: manager, events: events, cfg: cfg, logger: logger, metrics: m}, nil
}

func (p *Publisher) Start(rootCtx context.Context) func(context.Context) error {
	ctx, cancel := context.WithCancel(context.WithoutCancel(rootCtx))
	stop := make(chan struct{})
	done := make(chan struct{})
	ticker := time.NewTicker(p.cfg.PollInterval)
	go func() {
		defer close(done)
		p.run(ctx, ticker.C, stop)
	}()
	return func(shutdownCtx context.Context) error {
		defer cancel()
		ticker.Stop()
		close(stop)
		select {
		case <-done:
			return nil
		case <-shutdownCtx.Done():
			return fmt.Errorf("stop outbox publisher: %w", shutdownCtx.Err())
		}
	}
}

func (p *Publisher) run(ctx context.Context, ticks <-chan time.Time, stop <-chan struct{}) {
	p.logger.InfoContext(ctx, "starting outbox publisher")
	defer p.logger.InfoContext(ctx, "outbox publisher stopped")
	for {
		select {
		case <-stop:
			return
		case <-ticks:
			if err := p.poll(ctx); err != nil && ctx.Err() == nil {
				p.logger.ErrorContext(ctx, "failed to process outbox batch", "error", err)
			}
			if ctx.Err() == nil {
				p.recordPending(ctx)
			}
		}
	}
}

func (p *Publisher) poll(ctx context.Context) error {
	var results []model.Result
	err := p.txManager.Do(ctx, func(txCtx context.Context) error {
		events, err := p.repo.LockBatch(txCtx, p.cfg.BatchSize)
		if err != nil || len(events) == 0 {
			return err
		}
		results = p.publish(txCtx, events)
		if err := txCtx.Err(); err != nil {
			return err
		}
		return p.repo.SaveResults(txCtx, results)
	})
	if err != nil {
		return err
	}
	for _, result := range results {
		p.metrics.recordResult(ctx, result.Err)
	}
	return nil
}

func (p *Publisher) publish(ctx context.Context, events []model.Event) []model.Result {
	results := make([]model.Result, len(events))
	var group sync.WaitGroup
	for i, event := range events {
		group.Go(func() {
			err := p.events.Publish(ctx, event)
			results[i] = model.Result{ID: event.ID, Err: err}
			if err != nil {
				results[i].Delay = p.cfg.Retry.Delay(event.Attempts)
				p.logger.ErrorContext(ctx, "failed to publish outbox event", "event_id", event.ID,
					"trip_id", event.AggregateID, "attempt", event.Attempts+1, "error", err)
			}
		})
	}
	group.Wait()
	return results
}
