package disp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/fcalves233/captain_hook/internal/sign"
)

const (
	snippetBytes = 4096
	drainBytes   = 64 << 10
	userAgent    = "CaptainHook/1.0"
)

// NewHTTPClient returns the delivery client (SPEC §5.3). control is the dialer
// Control hook (the SSRF policy from M3); nil in M1.
func NewHTTPClient(control func(network, address string, c syscall.RawConn) error) *http.Client {
	dialer := &net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second, Control: control}
	return &http.Client{
		Transport: &http.Transport{
			Proxy:                 nil,
			DialContext:           dialer.DialContext,
			TLSHandshakeTimeout:   2 * time.Second,
			ResponseHeaderTimeout: 5 * time.Second,
			ForceAttemptHTTP2:     true,
			MaxIdleConns:          512,
			MaxIdleConnsPerHost:   32,
			IdleConnTimeout:       60 * time.Second,
			DisableCompression:    true,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// Result is the outcome of one HTTP execution.
type Result struct {
	Status        int // 0 if no response
	Location      string
	RetryAfterRaw string
	Snippet       string
	Err           error // transport error (Status == 0) or body read error
	Duration      time.Duration
}

// deliver sends one signed request. It returns the result and the headers that
// were sent (lowercase names, without webhook-signature) for the log.
func deliver(ctx context.Context, client *http.Client, j Job, now time.Time) (Result, map[string]string) {
	ts := now.Unix()
	headers := map[string]string{
		"content-type":      "application/json",
		"webhook-id":        j.EventID.String(),
		"webhook-timestamp": strconv.FormatInt(ts, 10),
		"user-agent":        userAgent,
	}
	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, j.URL, bytes.NewReader(j.Payload))
	if err != nil {
		return Result{Err: err}, headers
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("webhook-signature", sign.Sign(j.Keys, j.EventID.String(), ts, j.Payload))

	resp, err := client.Do(req)
	if err != nil {
		return Result{Err: err, Duration: time.Since(start)}, headers
	}
	defer func() { _ = resp.Body.Close() }()
	snip, rerr := io.ReadAll(io.LimitReader(resp.Body, snippetBytes))
	if rerr == nil {
		_, rerr = io.Copy(io.Discard, io.LimitReader(resp.Body, drainBytes))
	}
	return Result{
		Status:        resp.StatusCode,
		Location:      resp.Header.Get("Location"),
		RetryAfterRaw: resp.Header.Get("Retry-After"),
		Snippet:       sanitizeSnippet(snip),
		Err:           rerr,
		Duration:      time.Since(start),
	}, headers
}

// sanitizeSnippet drops a trailing incomplete UTF-8 sequence, replaces invalid
// bytes and removes NULs (Postgres TEXT rejects them).
func sanitizeSnippet(b []byte) string {
	// Cut a rune split by the read limit: walk back to the last rune start.
	if i := len(b) - 1; i >= 0 {
		start := i
		for start > 0 && i-start < utf8.UTFMax-1 && !utf8.RuneStart(b[start]) {
			start--
		}
		if utf8.RuneStart(b[start]) && !utf8.FullRune(b[start:]) {
			b = b[:start]
		}
	}
	return strings.ReplaceAll(strings.ToValidUTF8(string(b), "�"), "\x00", "")
}

func isTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}
