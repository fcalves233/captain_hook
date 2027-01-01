package disp

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fcalves233/captain_hook/internal/config"
	"github.com/fcalves233/captain_hook/internal/endpoints"
	"github.com/fcalves233/captain_hook/internal/secrets"
	"github.com/fcalves233/captain_hook/internal/sign"
	"github.com/fcalves233/captain_hook/internal/store"
	"github.com/fcalves233/captain_hook/internal/store/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

var testKeys = "1:" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))

func testConfig() config.Worker {
	return config.Worker{
		BatchSize: 32, MaxInFlight: 256,
		PollInterval: 50 * time.Millisecond, LeaseTTL: 30 * time.Second, MaxQueueWait: 5 * time.Second,
		RequestTimeout: 10 * time.Second, RecordTimeout: 5 * time.Second, ShutdownGrace: 20 * time.Second,
		SweepInterval: 15 * time.Second, HeartbeatInterval: 10 * time.Second, BreakerThreshold: 10, AutoDisableAfter: 120 * time.Hour,
	}
}

type env struct {
	t      *testing.T
	st     *store.Store
	kr     *secrets.Keyring
	tenant uuid.UUID
}

func newEnv(t *testing.T) *env {
	t.Helper()
	st := &store.Store{Pool: pgtest.Pool(t)}
	kr, err := secrets.ParseKeyring(testKeys, 1)
	if err != nil {
		t.Fatal(err)
	}
	tid, err := st.InsertTenant(t.Context(), "t")
	if err != nil {
		t.Fatal(err)
	}
	return &env{t: t, st: st, kr: kr, tenant: tid}
}

// endpoint registers url and returns its id and signing key.
func (e *env) endpoint(url string) (uuid.UUID, []byte) {
	e.t.Helper()
	id, secret, err := endpoints.Create(e.t.Context(), e.st, e.kr, endpoints.Params{TenantID: e.tenant, URL: url}, true)
	if err != nil {
		e.t.Fatal(err)
	}
	key, err := sign.ParseSecret(secret)
	if err != nil {
		e.t.Fatal(err)
	}
	return id, key
}

// event inserts an event and fans it out; it returns the event id and payload.
func (e *env) event() (uuid.UUID, []byte) {
	e.t.Helper()
	id := uuid.Must(uuid.NewV7())
	payload := []byte(`{"type":"invoice.paid","timestamp":"2026-12-07T10:15:00Z","data":{ "amount": 42 }}`)
	ctx := e.t.Context()
	if _, err := store.InsertEvent(ctx, e.st.Pool, store.NewEvent{ID: id, TenantID: e.tenant, RequestHash: []byte{0},
		EventType: "invoice.paid", PayloadRaw: payload, OccurredAt: time.Now()}); err != nil {
		e.t.Fatal(err)
	}
	if _, err := store.FanOut(ctx, e.st.Pool, id, e.tenant, "invoice.paid"); err != nil {
		e.t.Fatal(err)
	}
	return id, payload
}

// startWorker runs a worker until the test ends.
func (e *env) startWorker(cfg config.Worker) (*Worker, context.CancelFunc, <-chan error) {
	e.t.Helper()
	w := New(cfg, e.st, e.kr, NewHTTPClient(nil), slog.New(slog.NewJSONHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	stopped := make(chan struct{})
	go func() { done <- w.Run(ctx); close(stopped) }()
	e.t.Cleanup(func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(30 * time.Second):
			e.t.Error("worker did not stop")
		}
	})
	return w, cancel, done
}

type attemptRow struct {
	Status       string
	AttemptCount int
	LeaseSeq     int64
	LastHTTP     *int
	LastError    *string
	DeliveredAt  *time.Time
	DueInSeconds float64
	LockedBy     *string
	MaxAttempts  int
}

func (e *env) attempt(eventID uuid.UUID) attemptRow {
	e.t.Helper()
	var a attemptRow
	err := e.st.Pool.QueryRow(e.t.Context(), `
		SELECT status, attempt_count, lease_seq, last_http_status, last_error, delivered_at,
		       EXTRACT(EPOCH FROM next_attempt_at - NOW())::float8, locked_by, max_attempts
		FROM delivery_attempts WHERE event_id = $1`, eventID).
		Scan(&a.Status, &a.AttemptCount, &a.LeaseSeq, &a.LastHTTP, &a.LastError, &a.DeliveredAt, &a.DueInSeconds, &a.LockedBy, &a.MaxAttempts)
	if err != nil {
		e.t.Fatal(err)
	}
	return a
}

// waitStatus polls until the event's attempt leaves pending/in_flight.
func (e *env) waitStatus(eventID uuid.UUID, timeout time.Duration) attemptRow {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		a := e.attempt(eventID)
		if a.Status != "pending" && a.Status != "in_flight" {
			return a
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("attempt still %s after %v", a.Status, timeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

type logRow struct {
	Headers   map[string]string
	Status    *int
	Snippet   *string
	Error     *string
	LeaseLost bool
	Number    int
}

func (e *env) logs(eventID uuid.UUID) []logRow {
	e.t.Helper()
	rows, err := e.st.Pool.Query(e.t.Context(), `
		SELECT l.request_headers, l.response_status, l.response_body_snip, l.error_message, l.lease_lost, l.attempt_number
		FROM delivery_logs l JOIN delivery_attempts a ON a.id = l.attempt_id
		WHERE a.event_id = $1 ORDER BY l.id`, eventID)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []logRow
	for rows.Next() {
		var l logRow
		var raw []byte
		if err := rows.Scan(&raw, &l.Status, &l.Snippet, &l.Error, &l.LeaseLost, &l.Number); err != nil {
			e.t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &l.Headers); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, l)
	}
	if err := rows.Err(); err != nil {
		e.t.Fatal(err)
	}
	return out
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.st.Pool.Exec(e.t.Context(), sql, args...); err != nil {
		e.t.Fatal(err)
	}
}

func statusServer(t *testing.T, code int, hdr ...string) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i+1 < len(hdr); i += 2 {
			w.Header().Set(hdr[i], hdr[i+1])
		}
		w.WriteHeader(code)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// 1. 200 → delivered, signed, logged.
func TestDeliverSuccess(t *testing.T) {
	e := newEnv(t)
	type seen struct {
		h    http.Header
		body []byte
	}
	got := make(chan seen, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got <- seen{r.Header.Clone(), b}
		_, _ = io.WriteString(w, "thanks")
	}))
	defer srv.Close()
	_, key := e.endpoint(srv.URL + "/hook")
	id, payload := e.event()
	e.startWorker(testConfig())

	a := e.waitStatus(id, 10*time.Second)
	if a.Status != "delivered" || a.DeliveredAt == nil || a.LastHTTP == nil || *a.LastHTTP != 200 || a.LastError != nil || a.AttemptCount != 1 || a.LockedBy != nil {
		t.Fatalf("attempt %+v", a)
	}
	s := <-got
	if !bytes.Equal(s.body, payload) {
		t.Fatalf("body %s", s.body)
	}
	ts, err := strconv.ParseInt(s.h.Get("webhook-timestamp"), 10, 64)
	if err != nil || s.h.Get("webhook-id") != id.String() {
		t.Fatalf("headers %v", s.h)
	}
	if want := sign.Sign([][]byte{key}, id.String(), ts, payload); s.h.Get("webhook-signature") != want {
		t.Fatalf("signature %q, want %q", s.h.Get("webhook-signature"), want)
	}
	if s.h.Get("content-type") != "application/json" || s.h.Get("user-agent") != "CaptainHook/1.0" {
		t.Fatalf("headers %v", s.h)
	}
	logs := e.logs(id)
	if len(logs) != 1 {
		t.Fatalf("%d logs", len(logs))
	}
	l := logs[0]
	for _, k := range []string{"webhook-id", "webhook-timestamp", "content-type", "user-agent"} {
		if l.Headers[k] == "" {
			t.Errorf("log headers missing %s: %v", k, l.Headers)
		}
	}
	if _, ok := l.Headers["webhook-signature"]; ok {
		t.Error("signature logged")
	}
	if l.Status == nil || *l.Status != 200 || l.Snippet == nil || *l.Snippet != "thanks" || l.LeaseLost || l.Number != 1 {
		t.Errorf("log %+v", l)
	}
}

// 2. 503 → retrying.
func TestDeliver503(t *testing.T) {
	e := newEnv(t)
	e.endpoint(statusServer(t, 503).URL)
	id, _ := e.event()
	e.startWorker(testConfig())
	a := e.waitStatus(id, 10*time.Second)
	if a.Status != "retrying" || a.DueInSeconds <= 0 || a.LastError == nil || *a.LastError != "HTTP 503" || a.AttemptCount != 1 ||
		a.LastHTTP == nil || *a.LastHTTP != 503 {
		t.Fatalf("attempt %+v", a)
	}
}

// 3. 429 with Retry-After: 120.
func TestDeliver429RetryAfter(t *testing.T) {
	e := newEnv(t)
	e.endpoint(statusServer(t, 429, "Retry-After", "120").URL)
	id, _ := e.event()
	e.startWorker(testConfig())
	a := e.waitStatus(id, 10*time.Second)
	if a.Status != "retrying" || a.DueInSeconds < 119 {
		t.Fatalf("attempt %+v", a)
	}
}

// 4. 410 → dead_letter.
func TestDeliver410(t *testing.T) {
	e := newEnv(t)
	e.endpoint(statusServer(t, 410).URL)
	id, _ := e.event()
	e.startWorker(testConfig())
	a := e.waitStatus(id, 10*time.Second)
	if a.Status != "dead_letter" || a.LastError == nil || *a.LastError != "HTTP 410" {
		t.Fatalf("attempt %+v", a)
	}
}

// 5. 301 → dead_letter, redirect not followed.
func TestDeliver301(t *testing.T) {
	e := newEnv(t)
	var followed sync.Mutex
	hit := false
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		followed.Lock()
		hit = true
		followed.Unlock()
	}))
	defer target.Close()
	e.endpoint(statusServer(t, 301, "Location", target.URL+"/new").URL)
	id, _ := e.event()
	e.startWorker(testConfig())
	a := e.waitStatus(id, 10*time.Second)
	if a.Status != "dead_letter" || a.LastError == nil || *a.LastError != "endpoint URL moved permanently to "+target.URL+"/new" {
		t.Fatalf("attempt %+v", a)
	}
	followed.Lock()
	defer followed.Unlock()
	if hit {
		t.Fatal("redirect followed")
	}
}

// 6. 307 → retrying.
func TestDeliver307(t *testing.T) {
	e := newEnv(t)
	e.endpoint(statusServer(t, 307, "Location", "/elsewhere").URL)
	id, _ := e.event()
	e.startWorker(testConfig())
	a := e.waitStatus(id, 10*time.Second)
	if a.Status != "retrying" || a.LastError == nil || *a.LastError != "HTTP 307: temporary redirect to /elsewhere" {
		t.Fatalf("attempt %+v", a)
	}
}

// 7. Slow headers → timeout.
func TestDeliverSlowHeaders(t *testing.T) {
	e := newEnv(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(6 * time.Second):
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	e.endpoint(srv.URL)
	id, _ := e.event()
	e.startWorker(testConfig())
	a := e.waitStatus(id, 30*time.Second)
	if a.Status != "retrying" || a.LastError == nil || !strings.HasPrefix(*a.LastError, "timeout:") || a.LastHTTP != nil {
		t.Fatalf("attempt %+v", a)
	}
	if l := e.logs(id); len(l) != 1 || l[0].Status != nil || l[0].Error == nil {
		t.Fatalf("logs %+v", l)
	}
}

// 8. Huge response body is capped.
func TestDeliverHugeBody(t *testing.T) {
	e := newEnv(t)
	chunk := bytes.Repeat([]byte("x"), 1<<20)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for range 10 {
			if _, err := w.Write(chunk); err != nil {
				return
			}
		}
	}))
	defer srv.Close()
	e.endpoint(srv.URL)
	id, _ := e.event()
	e.startWorker(testConfig())
	a := e.waitStatus(id, 10*time.Second)
	if a.Status != "delivered" {
		t.Fatalf("attempt %+v", a)
	}
	l := e.logs(id)
	if len(l) != 1 || l[0].Snippet == nil || len(*l[0].Snippet) > 4096 || len(*l[0].Snippet) == 0 {
		t.Fatalf("snippet len")
	}
}

// 9. Exhaustion.
func TestDeliverExhausted(t *testing.T) {
	e := newEnv(t)
	e.endpoint(statusServer(t, 503).URL)
	id, _ := e.event()
	e.exec("UPDATE delivery_attempts SET max_attempts = 1 WHERE event_id = $1", id)
	e.startWorker(testConfig())
	a := e.waitStatus(id, 10*time.Second)
	if a.Status != "dead_letter" || a.LastError == nil || *a.LastError != "retries exhausted: HTTP 503" {
		t.Fatalf("attempt %+v", a)
	}
}

// 10. Fencing: a stale lease can't overwrite newer state.
func TestFencing(t *testing.T) {
	e := newEnv(t)
	e.endpoint("http://127.0.0.1:1/never")
	id, _ := e.event()
	ctx := t.Context()
	claimed, err := e.st.Claim(ctx, "w1", 10, 30*time.Second)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim: %v %d", err, len(claimed))
	}
	e.exec("UPDATE delivery_attempts SET lease_seq = lease_seq + 1 WHERE event_id = $1", id)
	before := e.attempt(id)

	lost, err := e.st.RecordFailure(ctx, claimed[0], StatusRetrying, time.Minute, ptr(503), "HTTP 503",
		store.LogEntry{AttemptNumber: 1, RequestHeaders: map[string]string{"webhook-id": id.String()}, ResponseStatus: ptr(503)})
	if err != nil || !lost {
		t.Fatalf("lost=%v err=%v", lost, err)
	}
	after := e.attempt(id)
	if after.Status != "in_flight" || after.LastError != nil || after.LeaseSeq != before.LeaseSeq || after.LastHTTP != nil {
		t.Fatalf("row changed: %+v", after)
	}
	lost, err = e.st.RecordSuccess(ctx, claimed[0], 200, store.LogEntry{AttemptNumber: 1})
	if err != nil || !lost || e.attempt(id).Status != "in_flight" {
		t.Fatalf("success fencing: lost=%v err=%v", lost, err)
	}
	l := e.logs(id)
	if len(l) != 2 || !l[0].LeaseLost || !l[1].LeaseLost {
		t.Fatalf("logs %+v", l)
	}
}

// 11. No duplicate claims under concurrency.
func TestNoDuplicateClaims(t *testing.T) {
	e := newEnv(t)
	ep, _ := e.endpoint("http://127.0.0.1:1/never")
	e.exec(`
		WITH ev AS (
		    INSERT INTO events (tenant_id, request_hash, event_type, payload_raw, occurred_at)
		    SELECT $1, '\x00', 't', '{}', NOW() FROM generate_series(1, 2000)
		    RETURNING id)
		INSERT INTO delivery_attempts (tenant_id, event_id, endpoint_id) SELECT $1, id, $2 FROM ev`, e.tenant, ep)

	type key struct {
		id  uuid.UUID
		seq int64
	}
	var mu sync.Mutex
	seen := map[key]int{}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				c, err := e.st.Claim(context.Background(), "w"+strconv.Itoa(i), 16, 30*time.Second)
				if err != nil {
					errs <- err
					return
				}
				if len(c) == 0 {
					return
				}
				mu.Lock()
				for _, x := range c {
					seen[key{x.AttemptID, x.LeaseSeq}]++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if len(seen) != 2000 {
		t.Fatalf("claimed %d distinct, want 2000", len(seen))
	}
	for k, n := range seen {
		if n != 1 {
			t.Fatalf("%v claimed %d times", k, n)
		}
	}
}

// 12. Inactive endpoint: never claimed.
func TestInactiveEndpointNotClaimed(t *testing.T) {
	e := newEnv(t)
	ep, _ := e.endpoint("http://127.0.0.1:1/never")
	id, _ := e.event()
	e.exec("UPDATE endpoints SET is_active = false WHERE id = $1", ep)
	c, err := e.st.Claim(t.Context(), "w", 32, 30*time.Second)
	if err != nil || len(c) != 0 {
		t.Fatalf("claimed %d %v", len(c), err)
	}
	if a := e.attempt(id); a.Status != "pending" || a.AttemptCount != 0 {
		t.Fatalf("attempt %+v", a)
	}
}

// 13. Graceful shutdown lets an in-flight request finish.
func TestGracefulShutdown(t *testing.T) {
	e := newEnv(t)
	started := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		time.Sleep(time.Second)
	}))
	defer srv.Close()
	e.endpoint(srv.URL)
	id, _ := e.event()
	_, cancel, done := e.startWorker(testConfig())

	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("request never started")
	}
	cancel()
	t0 := time.Now()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not return")
	}
	if time.Since(t0) < 500*time.Millisecond {
		t.Fatal("Run returned before the request finished")
	}
	if a := e.attempt(id); a.Status != "delivered" {
		t.Fatalf("attempt %+v", a)
	}
}

// Decrypt failure: the attempt is retried with the fixed internal error.
func TestDecryptFailure(t *testing.T) {
	e := newEnv(t)
	ep, _ := e.endpoint(statusServer(t, 200).URL)
	id, _ := e.event()
	e.exec("UPDATE endpoints SET secret_enc = $2 WHERE id = $1", ep, bytes.Repeat([]byte{1}, 40))
	e.startWorker(testConfig())
	a := e.waitStatus(id, 10*time.Second)
	if a.Status != "retrying" || a.LastError == nil || *a.LastError != decryptErr {
		t.Fatalf("attempt %+v", a)
	}
	l := e.logs(id)
	if len(l) != 1 || len(l[0].Headers) != 0 || l[0].Status != nil {
		t.Fatalf("logs %+v", l)
	}
}
