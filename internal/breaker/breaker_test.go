package breaker

import "testing"

func TestCountsAsFailure(t *testing.T) {
	for status, want := range map[int]bool{0: true, 301: true, 307: true, 400: true, 404: true, 408: true, 429: false, 500: true, 503: true} {
		if got := CountsAsFailure(status); got != want {
			t.Errorf("CountsAsFailure(%d) = %v, want %v", status, got, want)
		}
	}
}
