// Package chaos kills a real worker process mid-run and checks that nothing is
// lost and that duplicates stay within what one worker can hold.
package chaos

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/fcalves233/captain_hook/internal/endpoints"
	"github.com/fcalves233/captain_hook/internal/secrets"
	"github.com/fcalves233/captain_hook/internal/store"
	"github.com/fcalves233/captain_hook/internal/store/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

const (
	nEndpoints   = 10
	nEvents      = 200
	nAttempts    = nEndpoints * nEvents
	concurrency  = 8
	maxHeld      = nEndpoints * concurrency // the most one worker can have in flight
	gateFrom     = 300                      // responses are held from this request on
	minGated     = 40                       // requests held when the worker is killed
	deliverySlow = 100 * time.Millisecond
)

// receiver counts requests on arrival and can hold responses at a gate. A held
// request can't be recorded by the worker, which makes the kill deterministic.
type receiver struct {
	mu       sync.Mutex
	total    int
	seen     map[string]int // path + " " + webhook-id
	gated    int
	gateShut time.Time
	gate     chan struct{}
}

func (rc *receiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rc.mu.Lock()
	rc.total++
	rc.seen[r.URL.Path+" "+r.Header.Get("webhook-id")]++
	hold := rc.total >= gateFrom
	if hold && rc.gateShut.IsZero() {
		rc.gateShut = time.Now()
	}
	rc.mu.Unlock()

	time.Sleep(deliverySlow)
	if hold {
		rc.mu.Lock()
		rc.gated++
		rc.mu.Unlock()
		<-rc.gate
	}
	w.WriteHeader(http.StatusOK)
}

func (rc *receiver) snapshot() (total, unique, gated int, gateShut time.Time) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.total, len(rc.seen), rc.gated, rc.gateShut
}

// syncBuffer collects a process's output; exec writes it from a goroutine.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) tail(n int) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.b.Bytes()
	return string(b[max(0, len(b)-n):])
}

func buildWorker(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "worker")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	// No VCS stamp: git refuses a checkout owned by another user, which is what
	// a bind mount in the test-docker container looks like.
	out, err := exec.CommandContext(t.Context(), "go", "build", "-buildvcs=false", "-o", bin,
		"github.com/fcalves233/captain_hook/cmd/worker").CombinedOutput()
	if err != nil {
		t.Fatalf("build worker: %v\n%s", err, out)
	}
	return bin
}

// startWorker starts a worker process and kills it when the test ends. kill may
// be called earlier, and more than once.
func startWorker(t *testing.T, name, bin string, env []string) (kill func()) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), bin)
	cmd.Env = env
	out := &syncBuffer{}
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		t.Fatalf("start worker %s: %v", name, err)
	}
	var once sync.Once
	kill = func() {
		once.Do(func() {
			_ = cmd.Process.Kill() // fails only if it has already exited
			_ = cmd.Wait()         // "killed" is the expected outcome
		})
	}
	t.Cleanup(func() {
		kill()
		if t.Failed() {
			t.Logf("worker %s output (tail):\n%s", name, out.tail(8000))
		}
	})
	return kill
}

func TestKilledWorkerLosesNothing(t *testing.T) {
	dsn := pgtest.DSN(t)
	st := &store.Store{Pool: pgtest.Pool(t)}
	ctx := t.Context()
	count := func(sql string) int {
		t.Helper()
		var n int
		if err := st.Pool.QueryRow(ctx, sql).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	eventually := func(timeout time.Duration, what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out after %v waiting for %s", timeout, what)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	bin := buildWorker(t)

	rc := &receiver{seen: map[string]int{}, gate: make(chan struct{})}
	srv := httptest.NewServer(rc)
	defer srv.Close()
	openGate := sync.OnceFunc(func() { close(rc.gate) })
	defer openGate() // before srv.Close, which waits for the held requests

	keys := "1:" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{11}, 32))
	kr, err := secrets.ParseKeyring(keys, 1)
	if err != nil {
		t.Fatal(err)
	}
	tenant, err := st.InsertTenant(ctx, "chaos")
	if err != nil {
		t.Fatal(err)
	}
	for i := range nEndpoints {
		p := endpoints.Params{TenantID: tenant, URL: fmt.Sprintf("%s/ep/%d", srv.URL, i), RPS: 1000, Concurrency: concurrency}
		if _, _, err := endpoints.Create(ctx, st, kr, p, true); err != nil {
			t.Fatal(err)
		}
	}
	tag, err := st.Pool.Exec(ctx, `
		WITH ev AS (
		    INSERT INTO events (tenant_id, request_hash, event_type, payload_raw, occurred_at)
		    SELECT $1, '\x00', 't', '{}', NOW() FROM generate_series(1, $2) RETURNING id)
		INSERT INTO delivery_attempts (tenant_id, event_id, endpoint_id)
		SELECT $1, ev.id, e.id FROM ev CROSS JOIN endpoints e`, tenant, nEvents)
	if err != nil || tag.RowsAffected() != nAttempts {
		t.Fatalf("inserted %d attempts, %v", tag.RowsAffected(), err)
	}

	env := append(os.Environ(),
		"CAPTAINHOOK_DATABASE_URL="+dsn, "CAPTAINHOOK_KEYS="+keys, "CAPTAINHOOK_ACTIVE_KEY=1",
		"CAPTAINHOOK_LEASE_TTL=10s", "CAPTAINHOOK_RECORD_TIMEOUT=1s", "CAPTAINHOOK_MAX_QUEUE_WAIT=500ms",
		"CAPTAINHOOK_REQUEST_TIMEOUT=5s", "CAPTAINHOOK_SWEEP_INTERVAL=500ms", "CAPTAINHOOK_HEARTBEAT_INTERVAL=1s")

	// Worker A runs alone until enough of its requests are held, then dies.
	killA := startWorker(t, "A", bin, env)
	eventually(15*time.Second, "worker A to register", func() bool { return count("SELECT count(*) FROM workers") == 1 })
	var workerA string
	if err := st.Pool.QueryRow(ctx, "SELECT id FROM workers").Scan(&workerA); err != nil {
		t.Fatal(err)
	}
	eventually(30*time.Second, "requests held at the gate", func() bool { _, _, gated, _ := rc.snapshot(); return gated >= minGated })
	killA()
	_, _, gated, shut := rc.snapshot()
	if d := time.Since(shut); d > 3*time.Second {
		t.Fatalf("worker A died %v after the gate closed; its requests may have timed out first", d)
	}
	stranded := count("SELECT count(*) FROM delivery_attempts WHERE status = 'in_flight'")
	t.Logf("killed worker %s with %d requests held and %d attempts in flight", workerA, gated, stranded)
	if stranded < minGated {
		t.Fatalf("only %d attempts stranded, want at least %d", stranded, minGated)
	}

	openGate()
	recovery := time.Now()
	startWorker(t, "B", bin, env)
	startWorker(t, "C", bin, env)
	eventually(60*time.Second, "every attempt to be delivered", func() bool {
		return count("SELECT count(*) FROM delivery_attempts WHERE status = 'delivered'") == nAttempts
	})

	total, unique, _, _ := rc.snapshot()
	t.Logf("recovered in %v: %d requests, %d unique, %d duplicates", time.Since(recovery).Round(time.Millisecond), total, unique, total-unique)
	if unique != nAttempts {
		t.Errorf("receiver saw %d of %d deliveries", unique, nAttempts)
	}
	if n := count("SELECT count(*) FROM delivery_attempts WHERE attempt_count >= 2"); n < minGated {
		t.Errorf("%d attempts were redelivered after a sweep, want at least %d", n, minGated)
	}
	if dup := total - unique; dup > maxHeld {
		t.Errorf("%d duplicates, want at most %d", dup, maxHeld)
	}
}
