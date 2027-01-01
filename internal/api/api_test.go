package api

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"

	"github.com/google/uuid"

	"github.com/fcalves233/captain_hook/internal/auth"
	"github.com/fcalves233/captain_hook/internal/endpoints"
	"github.com/fcalves233/captain_hook/internal/ingest"
	"github.com/fcalves233/captain_hook/internal/secrets"
	"github.com/fcalves233/captain_hook/internal/store"
	"github.com/fcalves233/captain_hook/internal/store/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

type fixture struct {
	t      *testing.T
	st     *store.Store
	srv    *httptest.Server
	tenant uuid.UUID
	key    string
	ep     uuid.UUID

	notified atomic.Int32 // calls of the Notify hook
}

func setup(t *testing.T) *fixture {
	t.Helper()
	st := &store.Store{Pool: pgtest.Pool(t)}
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	s := &Server{Store: st, Auth: &auth.Authenticator{Store: st, Log: log}, Ingest: &ingest.Service{Store: st}, Log: log}
	f := &fixture{t: t, st: st}
	s.Notify = func() { f.notified.Add(1) }
	f.srv = httptest.NewServer(s.Handler())
	t.Cleanup(f.srv.Close)
	f.tenant, f.key = f.newTenant(nil)
	kr, err := secrets.ParseKeyring("1:"+base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{5}, 32)), 1)
	if err != nil {
		t.Fatal(err)
	}
	if f.ep, _, err = endpoints.Create(t.Context(), st, kr, endpoints.Params{TenantID: f.tenant, URL: "https://example.com/"}, false); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *fixture) newTenant(scopes []string) (uuid.UUID, string) {
	f.t.Helper()
	tid, err := f.st.InsertTenant(f.t.Context(), "t")
	if err != nil {
		f.t.Fatal(err)
	}
	return tid, f.newKey(tid, scopes)
}

func (f *fixture) newKey(tid uuid.UUID, scopes []string) string {
	f.t.Helper()
	_, key, err := auth.CreateKey(f.t.Context(), f.st, tid, "k", scopes)
	if err != nil {
		f.t.Fatal(err)
	}
	return key
}

type resp struct {
	status int
	header http.Header
	body   []byte
}

func (f *fixture) do(method, path, key string, body []byte, hdr ...string) resp {
	f.t.Helper()
	req, err := http.NewRequestWithContext(f.t.Context(), method, f.srv.URL+path, bytes.NewReader(body))
	if err != nil {
		f.t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		f.t.Fatal(err)
	}
	return resp{res.StatusCode, res.Header, b}
}

func errCode(t *testing.T, r resp) string {
	t.Helper()
	if ct := r.header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content-type %q", ct)
	}
	var e struct {
		Error struct{ Code, Message string } `json:"error"`
	}
	if err := json.Unmarshal(r.body, &e); err != nil || e.Error.Code == "" || e.Error.Message == "" {
		t.Fatalf("not an error body: %s", r.body)
	}
	return e.Error.Code
}

func TestPostEvent(t *testing.T) {
	f := setup(t)
	body := []byte(`{"type":"invoice.paid","data":{"amount":42}}`)

	r := f.do("POST", "/v1/events", f.key, body, "Idempotency-Key", "inv-1")
	var got ingestResponse
	if r.status != http.StatusAccepted || json.Unmarshal(r.body, &got) != nil || got.Attempts != 1 || got.ID == uuid.Nil {
		t.Fatalf("create: %d %s", r.status, r.body)
	}
	if r.header.Get("X-Request-Id") == "" {
		t.Error("no request id")
	}

	r = f.do("POST", "/v1/events", f.key, body, "Idempotency-Key", "inv-1")
	var again ingestResponse
	if r.status != http.StatusOK || json.Unmarshal(r.body, &again) != nil || again.ID != got.ID || again.Attempts != 1 {
		t.Fatalf("repeat: %d %s", r.status, r.body)
	}

	r = f.do("POST", "/v1/events", f.key, []byte(`{"type":"invoice.paid","data":{"amount":43}}`), "Idempotency-Key", "inv-1")
	if r.status != http.StatusConflict || errCode(t, r) != "idempotency_key_reused" {
		t.Fatalf("reuse: %d %s", r.status, r.body)
	}

	r = f.do("POST", "/v1/events", f.key, []byte(`{"type":"invoice.paid","data":[]}`))
	if r.status != http.StatusBadRequest || errCode(t, r) != "invalid_request" {
		t.Fatalf("invalid: %d %s", r.status, r.body)
	}

	big := []byte(`{"type":"a","data":{"p":"` + strings.Repeat("x", 300*1024) + `"}}`)
	r = f.do("POST", "/v1/events", f.key, big)
	if r.status != http.StatusRequestEntityTooLarge || errCode(t, r) != "payload_too_large" {
		t.Fatalf("too large body: %d %s", r.status, r.body)
	}
	envBig := []byte(`{"type":"a","data":{"p":"` + strings.Repeat("x", 262144) + `"}}`)
	r = f.do("POST", "/v1/events", f.key, envBig)
	if r.status != http.StatusRequestEntityTooLarge || errCode(t, r) != "payload_too_large" {
		t.Fatalf("too large envelope: %d %s", r.status, r.body)
	}

	r = f.do("POST", "/v1/events", "", body)
	if r.status != http.StatusUnauthorized || errCode(t, r) != "unauthorized" {
		t.Fatalf("no auth: %d %s", r.status, r.body)
	}

	readOnly := f.newKey(f.tenant, []string{"attempts:read"})
	r = f.do("POST", "/v1/events", readOnly, body)
	if r.status != http.StatusForbidden || errCode(t, r) != "forbidden" {
		t.Fatalf("no scope: %d %s", r.status, r.body)
	}
}

func TestGetEvent(t *testing.T) {
	f := setup(t)
	body := []byte(`{"type":"invoice.paid","timestamp":"2026-12-07T10:15:00Z","data":{ "b":1,  "a":2 }}`)
	r := f.do("POST", "/v1/events", f.key, body, "Idempotency-Key", "inv-1")
	var created ingestResponse
	if err := json.Unmarshal(r.body, &created); err != nil {
		t.Fatal(err)
	}

	r = f.do("GET", "/v1/events/"+created.ID.String(), f.key, nil)
	if r.status != http.StatusOK {
		t.Fatalf("get: %d %s", r.status, r.body)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(r.body, &raw); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"id", "type", "idempotency_key", "occurred_at", "created_at", "payload", "attempts"} {
		if _, ok := raw[k]; !ok {
			t.Errorf("missing %s", k)
		}
	}
	const wantPayload = `{"type":"invoice.paid","timestamp":"2026-12-07T10:15:00Z","data":{ "b":1,  "a":2 }}`
	if string(raw["payload"]) != wantPayload {
		t.Errorf("payload %s", raw["payload"])
	}
	var ev struct {
		ID             uuid.UUID `json:"id"`
		Type           string    `json:"type"`
		IdempotencyKey *string   `json:"idempotency_key"`
		OccurredAt     string    `json:"occurred_at"`
		Attempts       []map[string]json.RawMessage
	}
	if err := json.Unmarshal(r.body, &ev); err != nil {
		t.Fatal(err)
	}
	if ev.ID != created.ID || ev.Type != "invoice.paid" || ev.IdempotencyKey == nil || *ev.IdempotencyKey != "inv-1" ||
		ev.OccurredAt != "2026-12-07T10:15:00Z" || len(ev.Attempts) != 1 {
		t.Fatalf("event %+v", ev)
	}
	a := ev.Attempts[0]
	for _, k := range []string{"id", "endpoint_id", "status", "attempt_count", "max_attempts", "next_attempt_at",
		"last_http_status", "last_error", "delivered_at", "created_at", "updated_at"} {
		if _, ok := a[k]; !ok {
			t.Errorf("attempt missing %s", k)
		}
	}
	if string(a["status"]) != `"pending"` || string(a["last_http_status"]) != "null" || string(a["delivered_at"]) != "null" ||
		string(a["max_attempts"]) != "15" {
		t.Errorf("attempt %v", a)
	}

	r = f.do("POST", "/v1/events", f.key, []byte(`{"type":"a","data":{}}`))
	var noKey ingestResponse
	_ = json.Unmarshal(r.body, &noKey)
	r = f.do("GET", "/v1/events/"+noKey.ID.String(), f.key, nil)
	if !bytes.Contains(r.body, []byte(`"idempotency_key":null`)) {
		t.Errorf("null idempotency key: %s", r.body)
	}

	_, otherKey := f.newTenant(nil)
	r = f.do("GET", "/v1/events/"+created.ID.String(), otherKey, nil)
	if r.status != http.StatusNotFound || errCode(t, r) != "not_found" {
		t.Fatalf("other tenant: %d %s", r.status, r.body)
	}
	r = f.do("GET", "/v1/events/"+uuid.NewString(), f.key, nil)
	if r.status != http.StatusNotFound {
		t.Fatalf("unknown: %d", r.status)
	}
	r = f.do("GET", "/v1/events/not-a-uuid", f.key, nil)
	if r.status != http.StatusBadRequest || errCode(t, r) != "invalid_request" {
		t.Fatalf("bad uuid: %d %s", r.status, r.body)
	}
	writeOnly := f.newKey(f.tenant, []string{"events:write"})
	r = f.do("GET", "/v1/events/"+created.ID.String(), writeOnly, nil)
	if r.status != http.StatusForbidden {
		t.Fatalf("no scope: %d", r.status)
	}
}

func TestHealthAndNotFound(t *testing.T) {
	f := setup(t)
	for _, p := range []string{"/healthz", "/readyz"} {
		r := f.do("GET", p, "", nil)
		if r.status != http.StatusOK || strings.TrimSpace(string(r.body)) != `{"status":"ok"}` {
			t.Errorf("%s: %d %s", p, r.status, r.body)
		}
	}
	r := f.do("GET", "/nope", "", nil)
	if r.status != http.StatusNotFound || errCode(t, r) != "not_found" {
		t.Fatalf("unknown route: %d %s", r.status, r.body)
	}
	r = f.do("GET", "/healthz", "", nil, "X-Request-Id", "abc-123")
	if r.header.Get("X-Request-Id") != "abc-123" {
		t.Errorf("request id not propagated: %q", r.header.Get("X-Request-Id"))
	}
	long := strings.Repeat("x", 129)
	r = f.do("GET", "/healthz", "", nil, "X-Request-Id", long)
	if id := r.header.Get("X-Request-Id"); id == long || len(id) != 16 {
		t.Errorf("long request id kept: %q", id)
	}
}

func TestPanicRecovery(t *testing.T) {
	s := &Server{Log: slog.New(slog.NewJSONHandler(io.Discard, nil))}
	h := s.recoverer(requestID(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") })))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))
	if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), `"code":"internal"`) {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestPanicAfterWriteAborts(t *testing.T) {
	s := &Server{Log: slog.New(slog.NewJSONHandler(io.Discard, nil))}
	h := s.recoverer(requestID(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"partial":`))
		panic("boom")
	})))
	rec := httptest.NewRecorder()
	defer func() {
		v := recover()
		if err, ok := v.(error); !ok || !errors.Is(err, http.ErrAbortHandler) {
			t.Fatalf("recovered %v, want http.ErrAbortHandler", v)
		}
		if body := rec.Body.String(); body != `{"partial":` {
			t.Fatalf("second body appended: %s", body)
		}
	}()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))
}

func TestPostEventBodyReadError(t *testing.T) {
	s := &Server{Log: slog.New(slog.NewJSONHandler(io.Discard, nil))}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/events", iotest.ErrReader(io.ErrUnexpectedEOF))
	rec := httptest.NewRecorder()
	s.postEvent(rec, req)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `"code":"invalid_request"`) {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}
