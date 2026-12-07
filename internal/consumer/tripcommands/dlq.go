package tripcommands

import (
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func deadLetter(record *kgo.Record, topic, reason string, err error, occurredAt time.Time) *kgo.Record {
	occurredAt = occurredAt.UTC()
	headers := make([]kgo.RecordHeader, 0, len(record.Headers)+6)
	headers = append(headers, record.Headers...)
	headers = append(headers,
		kgo.RecordHeader{Key: "dlq.reason", Value: []byte(reason)},
		kgo.RecordHeader{Key: "dlq.error", Value: []byte(err.Error())},
		kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(record.Topic)},
		kgo.RecordHeader{Key: "dlq.original_partition", Value: strconv.AppendInt(nil, int64(record.Partition), 10)},
		kgo.RecordHeader{Key: "dlq.original_offset", Value: strconv.AppendInt(nil, record.Offset, 10)},
		kgo.RecordHeader{Key: "dlq.occurred_at", Value: occurredAt.AppendFormat(nil, time.RFC3339Nano)},
	)
	return &kgo.Record{Topic: topic, Key: record.Key, Value: record.Value, Headers: headers}
}
