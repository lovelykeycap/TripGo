package retry

import (
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func HTTP(response *http.Response) Decision {
	if response.StatusCode == http.StatusTooManyRequests {
		return RetryAfter(response.Header.Get("Retry-After"))
	}
	return Decision{Retry: response.StatusCode >= 500 && response.StatusCode < 600}
}

func RetryAfter(value string) Decision {
	value = strings.TrimSpace(value)
	seconds, err := strconv.ParseUint(value, 10, 64)
	if err == nil && seconds <= math.MaxInt64/uint64(time.Second) {
		return After(time.Duration(seconds) * time.Second)
	}
	if at, err := http.ParseTime(value); err == nil {
		return After(max(0, time.Until(at)))
	}
	return Decision{Retry: true}
}
