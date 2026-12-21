package tripcommands

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/lovelykeycap/TripGo/internal/infra/retry"
	"github.com/lovelykeycap/TripGo/internal/usecase/trip/create"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestDecodeCommand(t *testing.T) {
	value := commandJSON(t, uuid.New(), uuid.New(), uuid.New())
	const price = "price"
	for _, tt := range []struct {
		name, body, wantError string
	}{
		{name: "zero coordinates and price", body: string(value)},
		{name: "extra fields", body: strings.Replace(string(value), `"price":0`, `"price":0,"future_field":true`, 1)},
		{name: "price missing", body: strings.Replace(string(value), `"price":0`, `"Price":0`, 1), wantError: price},
		{name: "null price", body: strings.Replace(string(value), `"price":0`, `"price":null`, 1), wantError: price},
		{name: "null coordinate", body: strings.Replace(string(value), `"latitude":0`, `"latitude":null`, 1), wantError: ".latitude"},
		{name: "time without UTC", body: strings.Replace(string(value), `12:00:00Z`, `12:00:00+01:00`, 1), wantError: "issued_at"},
		{name: "trailing object", body: string(value) + `{}`, wantError: "decode command object"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			id, input, err := decodeCommand([]byte(tt.body))
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) {
					t.Fatalf("decode error = %v, want %q", err, tt.wantError)
				}
				return
			}
			if err != nil || id == uuid.Nil || input.UserID == uuid.Nil || input.DriverID == uuid.Nil || input.Price != 0 {
				t.Fatalf("decode command = %v, %+v, %v", id, input, err)
			}
		})
	}
}

func TestProcessCommand(t *testing.T) {
	publishErr := errors.New("DLQ unavailable")
	for _, tt := range []struct {
		name      string
		created   bool
		malformed bool
		publish   error
	}{
		{name: "create", created: true},
		{name: "duplicate"},
		{name: "invalid JSON", malformed: true},
		{name: "shutdown during failed DLQ publication", malformed: true, publish: publishErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			creator := NewMocktripCreator(ctrl)
			pub := NewMockproducer(ctrl)
			tracer := tracenoop.NewTracerProvider().Tracer("test")
			meter := metricnoop.NewMeterProvider().Meter("test")
			counter, err := meter.Int64Counter("consumed")
			if err != nil {
				t.Fatal(err)
			}
			pollCtx, stopPoll := context.WithCancel(t.Context())
			defer stopPoll()
			logger := slog.New(slog.DiscardHandler)
			step, err := newBrokerStep("kafka.publish", time.Second, retry.Policy{MaxAttempts: 1}, logger, meter)
			if err != nil {
				t.Fatal(err)
			}
			c := Consumer{
				creator: creator, producer: pub, publish: step, tracer: tracer, consumed: counter, dlq: "commands.dlq",
				logger: logger, pollCtx: pollCtx, slots: make(chan struct{}, 1),
			}
			id, userID, driverID := uuid.New(), uuid.New(), uuid.New()
			record := &kgo.Record{
				Topic: "commands", Key: []byte(driverID.String()), Value: commandJSON(t, id, userID, driverID),
				Partition: 3, Offset: 14, Timestamp: time.Unix(1, 0),
				Headers: []kgo.RecordHeader{
					{Key: "content-type", Value: []byte("application/json")},
					{Key: "dlq.ticket", Value: []byte("trip-14")},
					{Key: "dlq.reason", Value: []byte("previous reason")},
				},
			}
			if tt.malformed {
				record.Value = []byte(`{`)
				pub.EXPECT().Send(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, dlq *kgo.Record) error {
					if dlq.Topic != c.dlq || string(dlq.Key) != string(record.Key) || string(dlq.Value) != string(record.Value) {
						t.Fatalf("wrong DLQ record: %+v", dlq)
					}
					if len(dlq.Headers) < len(record.Headers) || !reflect.DeepEqual(dlq.Headers[:len(record.Headers)], record.Headers) {
						t.Errorf("DLQ did not preserve original headers: %v", dlq.Headers)
					}
					headers := make(map[string]string, len(dlq.Headers))
					for _, header := range dlq.Headers {
						headers[header.Key] = string(header.Value)
					}
					if at, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"]); err != nil || at.Location() != time.UTC {
						t.Fatalf("wrong DLQ timestamp: %q", headers["dlq.occurred_at"])
					}
					delete(headers, "dlq.occurred_at")
					want := map[string]string{
						"content-type": "application/json", "dlq.reason": invalidCommand,
						"dlq.ticket": "trip-14",
						"dlq.error":  "decode command object: unexpected end of JSON input", "dlq.original_topic": record.Topic,
						"dlq.original_partition": "3", "dlq.original_offset": "14",
					}
					if !reflect.DeepEqual(headers, want) {
						t.Errorf("DLQ headers = %v, want %v", headers, want)
					}
					if tt.publish != nil {
						stopPoll()
					}
					return tt.publish
				})
			} else {
				creator.EXPECT().CreateFromCommand(gomock.Any(), id, create.Input{UserID: userID, DriverID: driverID}).Return(tt.created, nil)
			}
			if err := c.process(t.Context(), pollCtx, record, &delivery{}); !errors.Is(err, tt.publish) {
				t.Fatalf("process error = %v, want %v", err, tt.publish)
			}
		})
	}
}

func TestConsumeUsesKafkaTraceParent(t *testing.T) {
	const traceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	for _, tt := range []struct {
		name, header string
	}{
		{name: "remote parent", header: traceParent},
		{name: "missing parent"},
		{name: "invalid parent", header: "invalid"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			t.Cleanup(func() {
				if err := provider.Shutdown(context.Background()); err != nil {
					t.Error(err)
				}
			})
			creator := NewMocktripCreator(gomock.NewController(t))
			creator.EXPECT().CreateFromCommand(gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil)
			counter, err := metricnoop.NewMeterProvider().Meter("test").Int64Counter("consumed")
			if err != nil {
				t.Fatal(err)
			}
			consumer := Consumer{
				creator: creator, tracer: provider.Tracer("test"), consumed: counter,
				pollCtx: t.Context(), slots: make(chan struct{}, 1),
			}
			record := &kgo.Record{Topic: "commands", Value: commandJSON(t, uuid.New(), uuid.New(), uuid.New())}
			if tt.header != "" {
				record.Headers = []kgo.RecordHeader{{Key: "traceparent", Value: []byte(tt.header)}}
			}
			if err := consumer.process(t.Context(), t.Context(), record, &delivery{}); err != nil {
				t.Fatal(err)
			}
			ended := recorder.Ended()
			if len(ended) != 1 || ended[0].SpanKind() != trace.SpanKindConsumer {
				t.Fatalf("expected one consumer span, got %v", ended)
			}
			span := ended[0]
			parent := span.Parent()
			if tt.header != traceParent {
				if parent.IsValid() {
					t.Fatalf("new consumer trace has parent %v", parent)
				}
				return
			}
			if !parent.IsRemote() || parent.SpanID().String() != "00f067aa0ba902b7" || span.SpanContext().TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" {
				t.Fatalf("consumer trace %v does not continue remote parent %v", span.SpanContext(), parent)
			}
		})
	}
}

func commandJSON(t *testing.T, id, userID, driverID uuid.UUID) []byte {
	t.Helper()
	point := map[string]float64{"latitude": 0, "longitude": 0}
	body, err := json.Marshal(map[string]any{
		"command_id": id, "user_id": userID, "driver_id": driverID,
		"start_point": point, "end_point": point, "price": 0, "issued_at": "2026-08-24T12:00:00Z",
	})
	if err != nil {
		t.Fatal(err)
	}
	return body
}
