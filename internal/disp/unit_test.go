package disp

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestClassify(t *testing.T) {
	netErr := errors.New("dial tcp: connection refused")
	tests := []struct {
		res          Result
		status, last string
	}{
		{Result{Status: 200}, StatusDelivered, ""},
		{Result{Status: 204}, StatusDelivered, ""},
		{Result{Status: 299}, StatusDelivered, ""},
		{Result{Status: 408}, StatusRetrying, "HTTP 408"},
		{Result{Status: 425}, StatusRetrying, "HTTP 425"},
		{Result{Status: 429}, StatusRetrying, "HTTP 429"},
		{Result{Status: 500}, StatusRetrying, "HTTP 500"},
		{Result{Status: 503}, StatusRetrying, "HTTP 503"},
		{Result{Status: 599}, StatusRetrying, "HTTP 599"},
		{Result{Status: 302, Location: "https://x/y"}, StatusRetrying, "HTTP 302: temporary redirect to https://x/y"},
		{Result{Status: 303, Location: "/m"}, StatusRetrying, "HTTP 303: temporary redirect to /m"},
		{Result{Status: 307, Location: "/m"}, StatusRetrying, "HTTP 307: temporary redirect to /m"},
		{Result{Status: 301, Location: "https://new/"}, StatusDeadLetter, "endpoint URL moved permanently to https://new/"},
		{Result{Status: 308, Location: "https://new/"}, StatusDeadLetter, "endpoint URL moved permanently to https://new/"},
		{Result{Status: 300}, StatusDeadLetter, "HTTP 300"},
		{Result{Status: 304}, StatusDeadLetter, "HTTP 304"},
		{Result{Status: 400}, StatusDeadLetter, "HTTP 400"},
		{Result{Status: 401}, StatusDeadLetter, "HTTP 401"},
		{Result{Status: 404}, StatusDeadLetter, "HTTP 404"},
		{Result{Status: 410}, StatusDeadLetter, "HTTP 410"},
		{Result{Status: 422}, StatusDeadLetter, "HTTP 422"},
		{Result{Status: 100}, StatusDeadLetter, "HTTP 100"},
		{Result{Err: netErr}, StatusRetrying, netErr.Error()},
		{Result{Err: context.DeadlineExceeded}, StatusRetrying, "timeout: context deadline exceeded"},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprint(tt.res.Status, tt.res.Err), func(t *testing.T) {
			s, l := classify(tt.res, 1, 15)
			if s != tt.status || l != tt.last {
				t.Fatalf("got %s %q, want %s %q", s, l, tt.status, tt.last)
			}
			// Exhaustion turns retry into dead_letter, never touches the others.
			s2, l2 := classify(tt.res, 15, 15)
			switch tt.status {
			case StatusRetrying:
				if s2 != StatusDeadLetter || l2 != "retries exhausted: "+tt.last {
					t.Fatalf("exhausted: %s %q", s2, l2)
				}
			default:
				if s2 != tt.status || l2 != tt.last {
					t.Fatalf("exhausted changed %s %q", s2, l2)
				}
			}
		})
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	tests := []struct {
		raw  string
		want time.Duration
	}{
		{"120", 120 * time.Second},
		{"0", 0},
		{" 5 ", 5 * time.Second},
		{"-3", 0},
		{now.Add(90 * time.Second).Format(http.TimeFormat), 90 * time.Second},
		{now.Add(-time.Hour).Format(http.TimeFormat), 0},
		{"soon", 0},
		{"1.5", 0},
		{"", 0},
		{"99999999999999", maxDelay},
	}
	for _, tt := range tests {
		if got := ParseRetryAfter(tt.raw, now); got != tt.want {
			t.Errorf("ParseRetryAfter(%q) = %v, want %v", tt.raw, got, tt.want)
		}
	}
}

func TestNextDelay(t *testing.T) {
	zero := func(int64) int64 { return 0 }
	top := func(n int64) int64 { return n - 1 }
	var seen int64
	spy := func(n int64) int64 { seen = n; return 0 }

	if d := nextDelay(1, 0, zero); d != 0 {
		t.Errorf("zero rand: %v", d)
	}
	if d := nextDelay(1, 45*time.Second, zero); d != 45*time.Second {
		t.Errorf("retry-after floor: %v", d)
	}
	if d := nextDelay(1, 0, top); d != 30*time.Second {
		t.Errorf("attempt 1 ceiling: %v", d)
	}
	if d := nextDelay(3, 0, top); d != 2*time.Minute {
		t.Errorf("attempt 3 ceiling: %v", d)
	}
	_ = nextDelay(2, 0, spy)
	if seen != int64(time.Minute)+1 {
		t.Errorf("attempt 2 rand bound: %d", seen)
	}
	for _, a := range []int{10, 15, 21, 40, 1000} {
		if d := nextDelay(a, 0, top); d != maxDelay {
			t.Errorf("attempt %d ceiling: %v", a, d)
		}
	}
	if d := nextDelay(1, 10*time.Hour, top); d != maxDelay {
		t.Errorf("retry-after above max: %v", d)
	}
	for range 1000 {
		if d := nextDelay(15, 0, nil); d < 0 || d > maxDelay {
			t.Fatalf("out of range: %v", d)
		}
	}
}

func TestSanitizeSnippet(t *testing.T) {
	euro := "€" // 3 bytes
	cut := []byte(strings.Repeat("a", 4094) + euro)[:4096]
	if s := sanitizeSnippet(cut); s != strings.Repeat("a", 4094) {
		t.Errorf("cut rune: len %d %q", len(s), s[len(s)-4:])
	}
	if s := sanitizeSnippet([]byte("ok " + euro)); s != "ok "+euro {
		t.Errorf("full rune dropped: %q", s)
	}
	if s := sanitizeSnippet([]byte("a\x00b\xffc")); s != "ab�c" {
		t.Errorf("invalid/NUL: %q", s)
	}
	if s := sanitizeSnippet(nil); s != "" {
		t.Errorf("empty: %q", s)
	}
	if s := sanitizeSnippet([]byte{0xe2}); s != "" {
		t.Errorf("lone lead byte: %q", s)
	}
}

func TestClassifyRedirectLocationSanitized(t *testing.T) {
	for _, code := range []int{301, 302, 303, 307, 308} {
		_, l := classify(Result{Status: code, Location: "/a\xff\x00b" + strings.Repeat("é", 1000)}, 1, 15)
		if !utf8.ValidString(l) || strings.ContainsRune(l, 0) || len(l) > 1024 {
			t.Errorf("%d: len %d valid %v", code, len(l), utf8.ValidString(l))
		}
		if !strings.Contains(l, "/a�b") {
			t.Errorf("%d: %q", code, l[:40])
		}
	}
}

func TestErrorText(t *testing.T) {
	long := errors.New(strings.Repeat("é", 600)) // 1200 bytes
	s := errorText(long)
	if len(s) > 1024 || !utf8.ValidString(s) || len(s) != 1024 {
		t.Errorf("truncation: len %d valid %v", len(s), utf8.ValidString(s))
	}
	if s := errorText(errors.New("a\x00b")); s != "ab" {
		t.Errorf("NUL: %q", s)
	}
	if s := errorText(fmt.Errorf("post: %w", context.DeadlineExceeded)); !strings.HasPrefix(s, "timeout: ") {
		t.Errorf("timeout prefix: %q", s)
	}
	if s := errorText(errors.New(strings.Repeat("a", 1023) + "é")); len(s) != 1023 {
		t.Errorf("boundary: len %d", len(s))
	}
}
