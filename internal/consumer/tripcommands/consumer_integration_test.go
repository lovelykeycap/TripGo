//go:build integration

package tripcommands

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"

	"github.com/lovelykeycap/TripGo/internal/infra/kafka"
	"github.com/lovelykeycap/TripGo/internal/infra/postgres"
	"github.com/lovelykeycap/TripGo/internal/infra/retry"
	"github.com/lovelykeycap/TripGo/internal/infra/telemetry/tripmetrics"
	"github.com/lovelykeycap/TripGo/internal/repository/processedcommand"
	triprepo "github.com/lovelykeycap/TripGo/internal/repository/trip"
	"github.com/lovelykeycap/TripGo/internal/repository/triphistory"
	"github.com/lovelykeycap/TripGo/internal/usecase/trip/create"
)

const integrationTimeout = 12 * time.Second

func TestIntegrationConsumeTripCommands(t *testing.T) {
	cfg, writer, pool := integrationClients(t)
	consumer, _ := startConsumer(t, t.Context(), cfg, pool, newDLQProducer(t, cfg))
	first, userID, driverID := uuid.New(), uuid.New(), uuid.New()
	last := uuid.New()
	cleanTrips(t, pool, userID)
	value := commandJSON(t, first, userID, driverID)
	records := []*kgo.Record{
		{Topic: cfg.Topic, Value: value, Key: []byte(driverID.String())},
		{Topic: cfg.Topic, Value: value, Key: []byte(driverID.String())},
		{Topic: cfg.Topic, Value: []byte(`{`), Key: []byte("broken"), Timestamp: time.Now().Add(-time.Hour)},
		{Topic: cfg.Topic, Value: commandJSON(t, last, userID, uuid.New())},
	}
	sendCommands(t, writer, records...)
	awaitOffset(t, consumer, 0, records[3].Offset+1)
	assertTrips(t, pool, userID, 2)
	assertDLQ(t, cfg, records[2])
}

func TestIntegrationShutdownDuringDLQFailure(t *testing.T) {
	cfg, writer, pool := integrationClients(t)
	pub := NewMockproducer(gomock.NewController(t))
	publishing, finish := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(finish) })
	defer release()
	pub.EXPECT().Send(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ *kgo.Record) error {
		close(publishing)
		select {
		case <-finish:
			return errors.New("DLQ unavailable")
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	consumer, reader := startConsumer(t, t.Context(), cfg, pool, pub)
	userID := uuid.New()
	cleanTrips(t, pool, userID)
	bad := &kgo.Record{Topic: cfg.Topic, Value: []byte(`{`), Key: []byte("broken")}
	blocked := &kgo.Record{Topic: cfg.Topic, Value: commandJSON(t, uuid.New(), userID, uuid.New())}
	other := &kgo.Record{Topic: cfg.Topic, Partition: 1, Value: commandJSON(t, uuid.New(), userID, uuid.New())}
	sendCommands(t, writer, bad, blocked, other)
	ctx, cancel := context.WithTimeout(t.Context(), integrationTimeout)
	defer cancel()
	select {
	case <-publishing:
	case <-ctx.Done():
		t.Fatal("consumer did not attempt DLQ publication")
	}
	awaitOffset(t, consumer, 1, other.Offset+1)
	assertTrips(t, pool, userID, 1)
	assertConsumerLag(t, reader, 2)
	stopErr := make(chan error, 1)
	go func() { stopErr <- consumer.Stop(ctx) }()
	<-consumer.pollCtx.Done()
	select {
	case err := <-stopErr:
		t.Fatalf("consumer stopped during DLQ publication: %v", err)
	default:
	}
	release()
	if err := <-stopErr; err != nil {
		t.Fatal(err)
	}
	assertTrips(t, pool, userID, 1)

	restarted, reader := startConsumer(t, t.Context(), cfg, pool, newDLQProducer(t, cfg))
	awaitOffset(t, restarted, 0, blocked.Offset+1)
	assertTrips(t, pool, userID, 2)
	assertDLQ(t, cfg, bad)
	assertConsumerLag(t, reader, 0)
}

func TestIntegrationPartitionRecoversAfterKafkaFailure(t *testing.T) {
	for _, tt := range []struct {
		operation string
		firstErr  error
		dialErr   syscall.Errno
	}{
		{"publish", kerr.RequestTimedOut, syscall.EHOSTUNREACH},
		{"commit", kerr.RebalanceInProgress, syscall.ENETUNREACH},
	} {
		t.Run(tt.operation, func(t *testing.T) {
			cfg, writer, pool := integrationClients(t)
			cfg.Workers = 1
			cfg.Publish.Retry.MaxAttempts = 2
			exhausted, restored := make(chan struct{}), make(chan struct{})
			var attempts int
			failWhileUnavailable := func() error {
				select {
				case <-restored:
					return nil
				default:
					attempts++
					if attempts == cfg.Publish.Retry.MaxAttempts {
						close(exhausted)
					}
					if attempts == 1 {
						return tt.firstErr
					}
					return &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", tt.dialErr)}
				}
			}

			ctx := t.Context()
			producer := newDLQProducer(t, cfg)
			pub := NewMockproducer(gomock.NewController(t))
			publish := pub.EXPECT().Send(gomock.Any(), gomock.Any())
			switch tt.operation {
			case "publish":
				calls := make(map[trace.SpanID]int)
				publish.DoAndReturn(func(ctx context.Context, record *kgo.Record) error {
					spanID := trace.SpanContextFromContext(ctx).SpanID()
					calls[spanID]++
					if !spanID.IsValid() || calls[spanID] > cfg.Publish.Retry.MaxAttempts {
						t.Errorf("consume span %s: %d attempts", spanID, calls[spanID])
					}
					if err := failWhileUnavailable(); err != nil {
						return err
					}
					return producer.Send(ctx, record)
				}).MinTimes(cfg.Publish.Retry.MaxAttempts + 1)
			case "commit":
				publish.DoAndReturn(producer.Send).Times(1)
				ctx = kgo.PreCommitFnContext(ctx, func(req *kmsg.OffsetCommitRequest) error {
					for _, topic := range req.Topics {
						for _, partition := range topic.Partitions {
							if partition.Partition == 0 {
								return failWhileUnavailable()
							}
						}
					}
					return nil
				})
			}
			consumer, reader := startConsumer(t, ctx, cfg, pool, pub)
			userID := uuid.New()
			cleanTrips(t, pool, userID)
			bad := &kgo.Record{Topic: cfg.Topic, Value: []byte(`{`), Key: []byte("broken")}
			blocked := &kgo.Record{Topic: cfg.Topic, Value: commandJSON(t, uuid.New(), userID, uuid.New())}
			other := &kgo.Record{Topic: cfg.Topic, Partition: 1, Value: commandJSON(t, uuid.New(), userID, uuid.New())}
			sendCommands(t, writer, bad, blocked)
			deadline, cancel := context.WithTimeout(t.Context(), integrationTimeout)
			defer cancel()
			select {
			case <-exhausted:
			case <-deadline.Done():
				t.Fatal("consumer did not exhaust Kafka attempts")
			}
			sendCommands(t, writer, other)
			awaitOffset(t, consumer, 1, other.Offset+1)
			assertTrips(t, pool, userID, 1)
			assertConsumerLag(t, reader, 2)

			close(restored)
			awaitOffset(t, consumer, 0, blocked.Offset+1)
			assertTrips(t, pool, userID, 2)
			assertDLQ(t, cfg, bad)
			assertConsumerLag(t, reader, 0)
		})
	}
}

func integrationClients(t *testing.T) (Settings, *kgo.Client, *pgxpool.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), integrationTimeout)
	defer cancel()
	brokers, databaseURL := os.Getenv("BROKER_BROKERS"), os.Getenv("DATABASE_URL")
	if brokers == "" || databaseURL == "" {
		t.Fatal("BROKER_BROKERS and DATABASE_URL are required for Kafka integration tests")
	}
	prefix := "tripgo-test-" + uuid.NewString()
	cfg := Settings{
		Brokers: strings.Split(brokers, ","), Topic: prefix + "-commands", DLQ: prefix + "-dlq", Group: prefix,
		Workers: 2, CommitTimeout: 2 * time.Second, FetchMaxWait: 250 * time.Millisecond, LagTimeout: 2 * time.Second,
		Publish: kafka.PublishSettings{
			Timeout: 2 * time.Second,
			Retry:   retry.Policy{MaxAttempts: 4, Initial: 200 * time.Millisecond, Max: time.Second, Multiplier: 2},
		},
	}
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	writer, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(writer.Close)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), integrationTimeout)
		defer cancel()
		deleteGroup := kmsg.NewPtrDeleteGroupsRequest()
		deleteGroup.Groups = []string{cfg.Group}
		if resp, err := deleteGroup.RequestWith(ctx, writer); err != nil {
			t.Errorf("delete test group: %v", err)
		} else if err := kerr.ErrorForCode(resp.Groups[0].ErrorCode); err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
			t.Errorf("delete test group: %v", err)
		}
		deleteTopics := kmsg.NewPtrDeleteTopicsRequest()
		deleteTopics.TopicNames = []string{cfg.Topic, cfg.DLQ}
		deleteTopics.Topics = []kmsg.DeleteTopicsRequestTopic{{Topic: &cfg.Topic}, {Topic: &cfg.DLQ}}
		if resp, err := deleteTopics.RequestWith(ctx, writer); err != nil {
			t.Errorf("delete test topics: %v", err)
		} else {
			for _, topic := range resp.Topics {
				if err := kerr.ErrorForCode(topic.ErrorCode); err != nil && !errors.Is(err, kerr.UnknownTopicOrPartition) {
					t.Errorf("delete test topic: %v", err)
				}
			}
		}
	})
	request := kmsg.NewPtrCreateTopicsRequest()
	request.Topics = []kmsg.CreateTopicsRequestTopic{
		{Topic: cfg.Topic, NumPartitions: 2, ReplicationFactor: 1},
		{Topic: cfg.DLQ, NumPartitions: 1, ReplicationFactor: 1},
	}
	resp, err := request.RequestWith(ctx, writer)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range resp.Topics {
		if err := kerr.ErrorForCode(topic.ErrorCode); err != nil {
			t.Fatal(err)
		}
	}
	return cfg, writer, pool
}

func newDLQProducer(t *testing.T, cfg Settings) *kafka.Producer {
	t.Helper()
	producer, err := kafka.NewProducer(cfg.Brokers, cfg.Publish, tracenoop.NewTracerProvider().Tracer("test"), metricnoop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), integrationTimeout)
		defer cancel()
		if err := producer.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return producer
}

func startConsumer(t *testing.T, ctx context.Context, cfg Settings, pool *pgxpool.Pool, sender producer) (*Consumer, *sdkmetric.ManualReader) {
	t.Helper()
	const queryTimeout = 3 * time.Second
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	trips := triprepo.New(pool, queryTimeout)
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	meter := provider.Meter("test")
	tracer := sdktrace.NewTracerProvider().Tracer("test")
	metrics, err := tripmetrics.New(meter, trips, logger)
	if err != nil {
		t.Fatal(err)
	}
	creator := create.New(trips, triphistory.New(pool, queryTimeout), processedcommand.New(queryTimeout),
		postgres.NewTxManager(pool, queryTimeout), tracer, logger, metrics)
	consumer, err := New(ctx, cfg, creator, sender, tracer, meter, logger)
	if err != nil {
		t.Fatal(err)
	}
	go consumer.Run()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), integrationTimeout)
		defer cancel()
		if err := consumer.Stop(ctx); err != nil {
			t.Error(err)
		}
	})
	return consumer, reader
}

func assertConsumerLag(t *testing.T, reader *sdkmetric.ManualReader, want int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), integrationTimeout)
	defer cancel()
	var metrics metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &metrics); err != nil {
		t.Fatal(err)
	}
	for _, scope := range metrics.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "tripgo.consumer.lag" {
				continue
			}
			gauge, ok := m.Data.(metricdata.Gauge[int64])
			if !ok || len(gauge.DataPoints) != 1 || gauge.DataPoints[0].Value != want || gauge.DataPoints[0].Attributes.Len() != 0 {
				t.Fatalf("consumer lag = %+v, want one unlabeled point with value %d", m.Data, want)
			}
			return
		}
	}
	t.Fatal("consumer lag measurement is missing")
}

func sendCommands(t *testing.T, writer *kgo.Client, records ...*kgo.Record) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), integrationTimeout)
	defer cancel()
	if err := writer.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func awaitOffset(t *testing.T, consumer *Consumer, partition int32, want int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), integrationTimeout)
	defer cancel()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		got := consumer.client.CommittedOffsets()[consumer.topic][partition].Offset
		if got >= want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("committed offset for partition %d = %d, want %d", partition, got, want)
		case <-ticker.C:
		}
	}
}

func assertDLQ(t *testing.T, cfg Settings, original *kgo.Record) {
	t.Helper()
	reader, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{cfg.DLQ: {0: kgo.NewOffset().AtStart()}}))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	ctx, cancel := context.WithTimeout(t.Context(), integrationTimeout)
	defer cancel()
	var got *kgo.Record
	for got == nil && ctx.Err() == nil {
		reader.PollRecords(ctx, 1).EachRecord(func(record *kgo.Record) { got = record })
	}
	if got == nil || string(got.Value) != string(original.Value) || string(got.Key) != string(original.Key) {
		t.Fatalf("DLQ record = %+v, want source key and value", got)
	}
}

func cleanTrips(t *testing.T, pool *pgxpool.Pool, userID uuid.UUID) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), integrationTimeout)
		defer cancel()
		if _, err := pool.Exec(ctx, "DELETE FROM trips WHERE user_id = $1", userID); err != nil {
			t.Errorf("delete test trips: %v", err)
		}
	})
}

func assertTrips(t *testing.T, pool *pgxpool.Pool, userID uuid.UUID, want int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), integrationTimeout)
	defer cancel()
	const query = `SELECT COUNT(*), COUNT(p.command_id) FROM trips t
		LEFT JOIN processed_commands p ON p.trip_id = t.id WHERE t.user_id = $1`
	var trips, commands int
	if err := pool.QueryRow(ctx, query, userID).Scan(&trips, &commands); err != nil {
		t.Fatal(err)
	}
	if trips != want || commands != want {
		t.Errorf("trips=%d, processed commands=%d, want %d each", trips, commands, want)
	}
}
