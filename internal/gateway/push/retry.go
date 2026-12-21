package push

import (
	"math"
	"strconv"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/lovelykeycap/TripGo/internal/infra/retry"
)

func transientFailure(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded:
		return true
	default:
		return retry.IsTimeout(err)
	}
}

func grpcRetry(err error, header, trailer metadata.MD) retry.Decision {
	if !transientFailure(err) {
		return retry.Decision{}
	}
	st, ok := status.FromError(err)
	if !ok {
		return retry.Decision{Retry: true}
	}

	if values := trailer.Get("grpc-retry-pushback-ms"); len(values) > 0 {
		ms, err := strconv.ParseUint(values[0], 10, 64)
		if len(values) != 1 || err != nil || ms > math.MaxInt64/uint64(time.Millisecond) {
			return retry.Decision{}
		}
		return retry.After(time.Duration(ms) * time.Millisecond)
	}
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.RetryInfo); ok {
			delay := info.GetRetryDelay()
			if delay.IsValid() && delay.AsDuration() >= 0 {
				return retry.After(delay.AsDuration())
			}
		}
	}
	if st.Code() == codes.ResourceExhausted {
		for _, md := range []metadata.MD{trailer, header} {
			if values := md.Get("retry-after"); len(values) > 0 {
				return retry.RetryAfter(values[0])
			}
		}
	}
	return retry.Decision{Retry: true}
}
