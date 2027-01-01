package disp

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

// eventually polls cond until it holds or the timeout expires.
func (e *env) eventually(timeout time.Duration, what string, cond func() bool) {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			e.t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (e *env) int(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.st.Pool.QueryRow(e.t.Context(), sql, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *env) breakerOpen(ep uuid.UUID) bool {
	e.t.Helper()
	return e.int("SELECT count(*) FROM endpoints WHERE id = $1 AND disabled_until > NOW() AND breaker_trips = 1 AND consecutive_failures >= 10", ep) == 1
}

func TestWorkerOpensBreaker(t *testing.T) {
	e := newEnv(t)
	ep, _ := e.endpoint(statusServer(t, 503).URL)
	e.exec("UPDATE endpoints SET max_concurrency = 1 WHERE id = $1", ep)
	for range 10 {
		e.event()
	}
	e.startWorker(testConfig())
	e.eventually(20*time.Second, "the breaker to open", func() bool { return e.breakerOpen(ep) })
}

func TestWorker429LeavesBreaker(t *testing.T) {
	e := newEnv(t)
	ep, _ := e.endpoint(statusServer(t, 429, "Retry-After", "120").URL)
	id, _ := e.event()
	e.startWorker(testConfig())
	if a := e.waitStatus(id, 10*time.Second); a.Status != "retrying" {
		t.Fatalf("attempt %+v", a)
	}
	if n := e.int(`SELECT count(*) FROM endpoints WHERE id = $1 AND consecutive_failures = 0
		AND failing_since IS NULL AND disabled_until IS NULL AND breaker_trips = 0`, ep); n != 1 {
		t.Fatal("a 429 touched the breaker")
	}
}
