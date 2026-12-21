package kafka

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"syscall"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestBrokerRetry(t *testing.T) {
	dialError := func(err error) error {
		return &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", err)}
	}
	for _, tt := range []struct {
		err  error
		want bool
	}{
		{kerr.LeaderNotAvailable, true},
		{kerr.RebalanceInProgress, true},
		{kerr.StaleMemberEpoch, true},
		{kgo.ErrRecordTimeout, true},
		{kgo.ErrMaxBuffered, true},
		{io.ErrUnexpectedEOF, true},
		{dialError(syscall.ECONNREFUSED), true},
		{dialError(syscall.EHOSTUNREACH), true},
		{dialError(syscall.ENETUNREACH), true},
		{dialError(syscall.ENETDOWN), true},
		{dialError(syscall.ECONNRESET), true},
		{dialError(syscall.EACCES), false},
		{context.DeadlineExceeded, true},
		{kerr.CorruptMessage, false},
		{kerr.MessageTooLarge, false},
		{kerr.TopicAuthorizationFailed, false},
		{kgo.ErrClientClosed, false},
		{context.Canceled, false},
	} {
		if got := BrokerRetry(fmt.Errorf("publish: %w", tt.err)); got.Retry != tt.want {
			t.Errorf("BrokerRetry(%v) = %t, want %t", tt.err, got.Retry, tt.want)
		}
	}
}
