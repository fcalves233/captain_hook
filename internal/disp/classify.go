package disp

import (
	"fmt"
	"strconv"
	"strings"
)

// Attempt statuses written by the worker.
const (
	StatusDelivered  = "delivered"
	StatusRetrying   = "retrying"
	StatusDeadLetter = "dead_letter"
)

// classify maps a delivery result to the next attempt status and last_error
// ("" for delivered). attemptCount is the 1-based count of this attempt.
func classify(res Result, attemptCount, maxAttempts int) (status, lastErr string) {
	switch c := res.Status; {
	case c == 0:
		status, lastErr = StatusRetrying, errorText(res.Err)
	case c >= 200 && c <= 299:
		return StatusDelivered, ""
	case c == 408 || c == 425 || c == 429 || (c >= 500 && c <= 599):
		status, lastErr = StatusRetrying, "HTTP "+strconv.Itoa(c)
	case c == 302 || c == 303 || c == 307:
		status, lastErr = StatusRetrying, dbText(fmt.Sprintf("HTTP %d: temporary redirect to %s", c, res.Location))
	case c == 301 || c == 308:
		return StatusDeadLetter, dbText("endpoint URL moved permanently to " + res.Location)
	default:
		return StatusDeadLetter, "HTTP " + strconv.Itoa(c)
	}
	if attemptCount >= maxAttempts {
		return StatusDeadLetter, dbText("retries exhausted: " + lastErr)
	}
	return status, lastErr
}

// errorText renders a transport error for the database: NULs removed,
// truncated to 1024 bytes on a UTF-8 boundary, "timeout: " prefix for timeouts.
func errorText(err error) string {
	if err == nil {
		return "unknown error"
	}
	s := err.Error()
	if isTimeout(err) {
		s = "timeout: " + s
	}
	return dbText(s)
}

// dbText makes endpoint- or error-derived text safe for a TEXT column:
// valid UTF-8, NULs removed, truncated to 1024 bytes on a UTF-8 boundary.
func dbText(s string) string {
	return truncateUTF8(strings.ReplaceAll(strings.ToValidUTF8(s, "�"), "\x00", ""), maxErrorBytes)
}

const maxErrorBytes = 1024

// truncateUTF8 cuts s to at most n bytes without splitting a rune.
func truncateUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && !isRuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func isRuneStart(b byte) bool { return b&0xC0 != 0x80 }
