package disp

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fcalves233/captain_hook/internal/store"
)

// limits sets an endpoint's rate and concurrency.
func (e *env) limits(ep uuid.UUID, rps, conc int) {
	e.t.Helper()
	e.exec("UPDATE endpoints SET rate_limit_rps = $2, max_concurrency = $3 WHERE id = $1", ep, rps, conc)
}

func (e *env) events(n int) {
	e.t.Helper()
	for range n {
		e.event()
	}
}

func (e *env) countStatus(status string) int {
	e.t.Helper()
	return e.int("SELECT count(*) FROM delivery_attempts WHERE status = $1", status)
}

func (e *env) waitDelivered(n int, timeout time.Duration) {
	e.t.Helper()
	e.eventually(timeout, "deliveries", func() bool { return e.countStatus("delivered") == n })
}

// waitStopped waits for Run to return without an error.
func (e *env) waitStopped(done <-chan error, timeout time.Duration) {
	e.t.Helper()
	select {
	case err := <-done:
		if err != nil {
			e.t.Fatal(err)
		}
	case <-time.After(timeout):
		e.t.Fatalf("Run did not return within %v", timeout)
	}
}

// 1. Shutdown hands back what was claimed but never sent.
func TestShutdownReleasesUnsent(t *testing.T) {
	e := newEnv(t)
	ep, _ := e.endpoint(statusServer(t, 200).URL)
	e.limits(ep, 1, 8)
	e.events(8)
	w, cancel, done := e.startWorker(testConfig())
	e.eventually(10*time.Second, "the first delivery", func() bool { return e.countStatus("delivered") > 0 })
	if n := e.int("SELECT count(*) FROM workers WHERE id = $1", w.ID()); n != 1 {
		t.Fatalf("worker not registered: %d rows", n)
	}
	cancel()
	e.waitStopped(done, 3*time.Second)

	if n := e.countStatus("in_flight"); n != 0 {
		t.Fatalf("%d attempts still in flight", n)
	}
	unsent := 8 - e.countStatus("delivered")
	if n := e.int("SELECT count(*) FROM delivery_attempts WHERE status = 'pending' AND attempt_count = 0 AND lease_seq >= 1 AND locked_by IS NULL"); n != unsent || unsent == 0 {
		t.Fatalf("%d attempts released cleanly, want %d (> 0)", n, unsent)
	}
	if n := e.int("SELECT count(*) FROM workers"); n != 0 {
		t.Fatalf("%d registry rows left", n)
	}
}

// 2. A finished delivery wakes the poller; the 10s tick never fires.
func TestWakeOnFinish(t *testing.T) {
	e := newEnv(t)
	ep, _ := e.endpoint(statusServer(t, 200).URL)
	e.limits(ep, 1000, 2)
	e.events(20)
	cfg := testConfig()
	cfg.PollInterval = 10 * time.Second
	e.startWorker(cfg)
	e.waitDelivered(20, 5*time.Second)
}

// 3. Claim caps stop a low rate limit from causing claim/release churn.
func TestNoClaimReleaseChurn(t *testing.T) {
	e := newEnv(t)
	ep, _ := e.endpoint(statusServer(t, 200).URL)
	e.limits(ep, 2, 8)
	e.exec(`
		WITH ev AS (
		    INSERT INTO events (tenant_id, request_hash, event_type, payload_raw, occurred_at)
		    SELECT $1, '\x00', 't', '{}', NOW() FROM generate_series(1, 200) RETURNING id)
		INSERT INTO delivery_attempts (tenant_id, event_id, endpoint_id) SELECT $1, id, $2 FROM ev`, e.tenant, ep)
	_, cancel, done := e.startWorker(testConfig())
	time.Sleep(5 * time.Second) // the measurement window, not a wait for a condition
	cancel()
	e.waitStopped(done, 5*time.Second)
	delivered, claims := e.countStatus("delivered"), e.int("SELECT SUM(lease_seq)::int FROM delivery_attempts")
	t.Logf("%d delivered with %d claims", delivered, claims)
	if delivered == 0 || claims > delivered+20 {
		t.Fatalf("%d claims for %d deliveries", claims, delivered)
	}
}

// 4. An attempt stranded by a dead worker is swept and delivered.
func TestSweeperEndToEnd(t *testing.T) {
	e := newEnv(t)
	e.endpoint(statusServer(t, 200).URL)
	id, _ := e.event()
	e.exec(`UPDATE delivery_attempts SET status = 'in_flight', attempt_count = 1, lease_seq = 1,
		locked_by = 'dead-worker', locked_until = NOW() - interval '1 second'`)
	cfg := testConfig()
	cfg.SweepInterval = 100 * time.Millisecond
	e.startWorker(cfg)
	e.waitDelivered(1, 10*time.Second)
	if a := e.attempt(id); a.AttemptCount != 2 || a.LeaseSeq != 2 {
		t.Fatalf("attempt %+v", a)
	}
}

// 5. The rate split follows the worker registry.
func TestRateSplitFollowsRegistry(t *testing.T) {
	e := newEnv(t)
	cfg := testConfig()
	cfg.HeartbeatInterval = 50 * time.Millisecond
	w, _, _ := e.startWorker(cfg)
	e.eventually(10*time.Second, "registration", func() bool { return e.int("SELECT count(*) FROM workers") == 1 })
	e.exec("INSERT INTO workers (id) VALUES ('other-1'), ('other-2')")
	e.eventually(5*time.Second, "live = 3", func() bool { return w.limiters.Live() == 3 })
	e.exec("UPDATE workers SET heartbeat_at = NOW() - interval '31 seconds' WHERE id LIKE 'other-%'")
	e.eventually(5*time.Second, "live = 1", func() bool { return w.limiters.Live() == 1 })
}

// 6. Half-open sends exactly one probe; its success closes the breaker.
func TestBreakerClosesAfterProbe(t *testing.T) {
	e := newEnv(t)
	var healthy atomic.Bool
	arrived, gate := make(chan struct{}, 64), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !healthy.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		arrived <- struct{}{}
		<-gate
	}))
	defer srv.Close()
	var open sync.Once
	defer open.Do(func() { close(gate) })
	ep, _ := e.endpoint(srv.URL)
	const n = 15
	e.events(n)
	e.startWorker(testConfig())
	e.eventually(20*time.Second, "the breaker to open and drain", func() bool { return e.breakerOpen(ep) && e.countStatus("in_flight") == 0 })

	healthy.Store(true)
	e.exec(`WITH x AS (UPDATE endpoints SET disabled_until = NOW() - interval '1 second')
		UPDATE delivery_attempts SET next_attempt_at = NOW() - interval '1 second'`)
	select {
	case <-arrived:
	case <-time.After(10 * time.Second):
		t.Fatal("no probe")
	}
	select {
	case <-arrived:
		t.Fatal("a second request arrived while the probe was in flight")
	case <-time.After(500 * time.Millisecond): // several poll ticks
	}
	open.Do(func() { close(gate) })
	e.waitDelivered(n, 15*time.Second)
	if c := e.int("SELECT count(*) FROM endpoints WHERE consecutive_failures = 0 AND disabled_until IS NULL AND breaker_trips = 0 AND failing_since IS NULL"); c != 1 {
		t.Fatal("the breaker did not close")
	}
}

// failingLoads fails the first LoadJobs call.
type failingLoads struct {
	*store.Store
	calls atomic.Int32
}

func (f *failingLoads) LoadJobs(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]store.JobRow, error) {
	if f.calls.Add(1) == 1 {
		return nil, errors.New("injected failure")
	}
	return f.Store.LoadJobs(ctx, ids)
}

// 7. A failed LoadJobs releases the claimed rows.
func TestLoadJobsFailureReleases(t *testing.T) {
	e := newEnv(t)
	e.endpoint(statusServer(t, 200).URL)
	id, _ := e.event()
	fl := &failingLoads{Store: e.st}
	e.startWorkerWith(testConfig(), fl)
	e.waitDelivered(1, 10*time.Second)
	// Released (uncounted), then claimed again well before the 30s lease ended.
	if a := e.attempt(id); a.AttemptCount != 1 || a.LeaseSeq != 2 || fl.calls.Load() != 2 {
		t.Fatalf("attempt %+v after %d loads", a, fl.calls.Load())
	}
}

// 8. A 429 halves the endpoint's rate and leaves the breaker alone.
func TestWorker429HalvesRate(t *testing.T) {
	e := newEnv(t)
	ep, _ := e.endpoint(statusServer(t, 429, "Retry-After", "120").URL)
	id, _ := e.event()
	w, _, _ := e.startWorker(testConfig())
	if a := e.waitStatus(id, 10*time.Second); a.Status != "retrying" {
		t.Fatalf("attempt %+v", a)
	}
	w.limiters.mu.Lock()
	factor := w.limiters.entries[ep].factor
	w.limiters.mu.Unlock()
	if factor != 0.5 {
		t.Fatalf("factor %v, want 0.5", factor)
	}
	if n := e.int("SELECT count(*) FROM endpoints WHERE consecutive_failures = 0 AND failing_since IS NULL AND disabled_until IS NULL AND breaker_trips = 0"); n != 1 {
		t.Fatal("a 429 touched the breaker")
	}
}

// 9. Attempts that can't be signed use neither tokens nor slots.
func TestDecryptFailuresDontBlock(t *testing.T) {
	e := newEnv(t)
	ep, _ := e.endpoint(statusServer(t, 200).URL)
	e.limits(ep, 1, 8)
	e.events(8)
	var good []byte
	if err := e.st.Pool.QueryRow(t.Context(), "SELECT secret_enc FROM endpoints WHERE id = $1", ep).Scan(&good); err != nil {
		t.Fatal(err)
	}
	e.exec("UPDATE endpoints SET secret_enc = $2 WHERE id = $1", ep, bytes.Repeat([]byte{1}, 40))
	e.startWorker(testConfig())
	e.eventually(5*time.Second, "8 recorded failures", func() bool {
		return e.int("SELECT count(*) FROM delivery_attempts WHERE status = 'retrying' AND last_error = $1", decryptErr) == 8
	})
	if n := e.int("SELECT count(*) FROM endpoints WHERE consecutive_failures = 0"); n != 1 {
		t.Fatal("a decrypt failure touched the breaker")
	}
	e.exec("UPDATE endpoints SET secret_enc = $2 WHERE id = $1", ep, good)
	e.exec("UPDATE delivery_attempts SET next_attempt_at = NOW()")
	e.eventually(5*time.Second, "delivery to resume", func() bool { return e.countStatus("delivered") > 0 })
}
