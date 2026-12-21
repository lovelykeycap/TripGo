package push

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestGRPCRetry(t *testing.T) {
	for _, tt := range []struct {
		err  error
		want bool
	}{
		{status.Error(codes.Unavailable, "unavailable"), true},
		{status.Error(codes.ResourceExhausted, "limited"), true},
		{status.Error(codes.DeadlineExceeded, "timeout"), true},
		{context.DeadlineExceeded, true},
		{status.Error(codes.InvalidArgument, "invalid"), false},
		{status.Error(codes.PermissionDenied, "denied"), false},
		{context.Canceled, false},
	} {
		got := grpcRetry(fmt.Errorf("push: %w", tt.err), nil, nil)
		if got.Retry != tt.want || got.After != nil {
			t.Errorf("grpcRetry(%v) = %+v, want retry = %t", tt.err, got, tt.want)
		}
	}
}

func TestGRPCRetryDelay(t *testing.T) {
	limited := status.New(codes.ResourceExhausted, "limited")
	withDelay, err := limited.WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(50 * time.Millisecond)})
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		err     error
		header  metadata.MD
		trailer metadata.MD
		want    time.Duration
	}{
		{withDelay.Err(), nil, nil, 50 * time.Millisecond},
		{limited.Err(), metadata.Pairs("retry-after", "2"), nil, 2 * time.Second},
		{limited.Err(), nil, metadata.Pairs("grpc-retry-pushback-ms", "120"), 120 * time.Millisecond},
	} {
		got := grpcRetry(tt.err, tt.header, tt.trailer)
		if !got.Retry || got.After == nil || *got.After != tt.want {
			t.Errorf("grpcRetry(%v) = %+v, want delay %s", tt.err, got, tt.want)
		}
	}
	if grpcRetry(limited.Err(), nil, metadata.Pairs("grpc-retry-pushback-ms", "-1")).Retry {
		t.Error("negative pushback must stop retries")
	}
}
