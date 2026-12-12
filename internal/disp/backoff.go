package disp

import (
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	base     = 30 * time.Second
	maxDelay = 4 * time.Hour
)

// randInt64N returns a uniform value in [0, n); tests replace it.
type randInt64N func(n int64) int64

// nextDelay is SPEC §5.5's full-jitter backoff. attempt is the 1-based count of
// the attempt that just failed.
func nextDelay(attempt int, retryAfter time.Duration, rnd randInt64N) time.Duration {
	if rnd == nil {
		rnd = rand.Int64N
	}
	ceiling := min(maxDelay, base<<min(attempt-1, 20))
	d := time.Duration(rnd(int64(ceiling) + 1)) // full jitter in [0, ceiling]
	return min(max(d, retryAfter), maxDelay)    // honour Retry-After on 429/503
}

// ParseRetryAfter parses a Retry-After value: non-negative integer seconds or
// an HTTP date (max(0, t-now)). Anything else gives 0.
func ParseRetryAfter(raw string, now time.Time) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(raw, 10, 64); err == nil {
		if secs < 0 {
			return 0
		}
		if secs > int64(maxDelay/time.Second) {
			return maxDelay
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(raw); err == nil {
		return max(0, t.Sub(now))
	}
	return 0
}
