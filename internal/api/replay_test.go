package api

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func (f *fixture) exec(sql string, args ...any) {
	f.t.Helper()
	if _, err := f.st.Pool.Exec(f.t.Context(), sql, args...); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) int(sql string, args ...any) int {
	f.t.Helper()
	var n int
	if err := f.st.Pool.QueryRow(f.t.Context(), sql, args...).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

// deadLetter inserts one dead letter created age ago on the fixture's endpoint.
func (f *fixture) deadLetter(age time.Duration) uuid.UUID {
	f.t.Helper()
	var id uuid.UUID
	err := f.st.Pool.QueryRow(f.t.Context(), `
		WITH ev AS (
		    INSERT INTO events (tenant_id, request_hash, event_type, payload_raw, occurred_at)
		    VALUES ($1, '\x00', 't', '{}', NOW()) RETURNING id)
		INSERT INTO delivery_attempts (tenant_id, event_id, endpoint_id, status, attempt_count, created_at)
		SELECT $1, id, $2, 'dead_letter', 15, NOW() - $3::interval FROM ev RETURNING id`, f.tenant, f.ep, age).Scan(&id)
	if err != nil {
		f.t.Fatal(err)
	}
	return id
}

func (f *fixture) autoDisable() {
	f.t.Helper()
	f.exec("UPDATE endpoints SET is_active = false, auto_disabled_at = NOW(), consecutive_failures = 12 WHERE id = $1", f.ep)
}

func (f *fixture) wantError(path, key, body string, status int, code string) {
	f.t.Helper()
	before := f.notified.Load()
	r := f.do("POST", path, key, []byte(body))
	if r.status != status || errCode(f.t, r) != code {
		f.t.Errorf("POST %s %q: %d %s, want %d %s", path, body, r.status, r.body, status, code)
	}
	if f.notified.Load() != before {
		f.t.Errorf("POST %s %q: notified on an error", path, body)
	}
}

func (f *fixture) wantOK(path, key, body, want string) {
	f.t.Helper()
	before := f.notified.Load()
	r := f.do("POST", path, key, []byte(body))
	if r.status != http.StatusOK || strings.TrimSpace(string(r.body)) != want {
		f.t.Fatalf("POST %s %q: %d %s, want 200 %s", path, body, r.status, r.body, want)
	}
	if f.notified.Load() != before+1 {
		f.t.Errorf("POST %s %q: notified %d times, want once", path, body, f.notified.Load()-before)
	}
}

func TestReplayRoutesCommon(t *testing.T) {
	f := setup(t)
	attempt := f.deadLetter(time.Hour)
	manageOnly := f.newKey(f.tenant, []string{"endpoints:manage", "attempts:read", "events:write"})
	replayOnly := f.newKey(f.tenant, []string{"attempts:replay", "attempts:read", "events:write"})
	_, foreign := f.newTenant(nil)
	big := `{"since":"` + strings.Repeat("x", 4096) + `"}`

	routes := []struct {
		prefix, suffix, id, noScope string
		badBodies                   []string
	}{
		{"/v1/attempts/", "/replay", attempt.String(), manageOnly, []string{`{"since":"2027-01-01T00:00:00Z"}`, `{"replay":true}`}},
		{"/v1/endpoints/", "/replay", f.ep.String(), manageOnly, []string{`{"replay":true}`, `{"since":"yesterday"}`, `{"since":5}`}},
		{"/v1/endpoints/", "/enable", f.ep.String(), replayOnly, []string{`{"since":"2027-01-01T00:00:00Z"}`, `{"replay":"yes"}`}},
	}
	for _, rt := range routes {
		path := rt.prefix + rt.id + rt.suffix
		f.wantError(path, "", "", http.StatusUnauthorized, "unauthorized")
		f.wantError(path, rt.noScope, "", http.StatusForbidden, "forbidden")
		f.wantError(path, foreign, "", http.StatusNotFound, "not_found")
		f.wantError(rt.prefix+uuid.NewString()+rt.suffix, f.key, "", http.StatusNotFound, "not_found")
		f.wantError(rt.prefix+"nope"+rt.suffix, f.key, "", http.StatusBadRequest, "invalid_request")
		f.wantError(path, f.key, big, http.StatusRequestEntityTooLarge, "payload_too_large")
		for _, body := range append(rt.badBodies, `{} {}`, `{}x`, `[]`, `null`, `{`, `{"nope":1}`) {
			f.wantError(path, f.key, body, http.StatusBadRequest, "invalid_request")
		}
	}
	if n := f.int("SELECT count(*) FROM delivery_attempts WHERE status = 'dead_letter'"); n != 1 {
		t.Fatal("a refused request replayed the attempt")
	}
}

func TestReplayAttemptRoute(t *testing.T) {
	f := setup(t)
	a, b := f.deadLetter(time.Hour), f.deadLetter(time.Hour)
	path := "/v1/attempts/" + a.String() + "/replay"
	f.wantOK(path, f.key, "", `{"id":"`+a.String()+`","status":"pending"}`)
	f.wantError(path, f.key, "", http.StatusConflict, "not_dead_letter")
	f.wantOK("/v1/attempts/"+b.String()+"/replay", f.key, "{}", `{"id":"`+b.String()+`","status":"pending"}`)
	f.autoDisable()
	f.wantError(path, f.key, "", http.StatusConflict, "endpoint_disabled")
}

func TestReplayEndpointRoute(t *testing.T) {
	f := setup(t)
	path := "/v1/endpoints/" + f.ep.String() + "/replay"
	f.deadLetter(3 * time.Hour)
	f.deadLetter(2 * time.Hour)
	f.deadLetter(time.Minute)
	replayOnly := f.newKey(f.tenant, []string{"attempts:replay"})
	f.wantOK(path, replayOnly, `{"since":"`+time.Now().Add(-time.Hour).Format(time.RFC3339)+`"}`, `{"replayed":1}`)
	f.wantOK(path, f.key, "", `{"replayed":2}`)
	f.wantOK(path, f.key, "{}", `{"replayed":0}`)
	f.autoDisable()
	f.wantError(path, f.key, "", http.StatusConflict, "endpoint_disabled")
}

func TestEnableRoute(t *testing.T) {
	f := setup(t)
	path := "/v1/endpoints/" + f.ep.String() + "/enable"
	enabled := func(n string) string { return `{"id":"` + f.ep.String() + `","is_active":true,"replayed":` + n + `}` }
	active := func() int {
		return f.int("SELECT count(*) FROM endpoints WHERE id = $1 AND is_active AND auto_disabled_at IS NULL AND consecutive_failures = 0", f.ep)
	}
	deadLetters := func() int {
		return f.int("SELECT count(*) FROM delivery_attempts WHERE status = 'dead_letter'")
	}
	f.deadLetter(time.Hour)
	f.deadLetter(time.Hour)
	f.autoDisable()

	// Managing endpoints doesn't include replaying: refused before any change.
	manageOnly := f.newKey(f.tenant, []string{"endpoints:manage"})
	f.wantError(path, manageOnly, `{"replay":true}`, http.StatusForbidden, "forbidden")
	if active() != 0 || deadLetters() != 2 {
		t.Fatal("a forbidden enable with replay changed something")
	}
	f.wantOK(path, manageOnly, `{"replay":false}`, enabled("0"))
	if active() != 1 || deadLetters() != 2 {
		t.Fatalf("enable without replay: active %d, %d dead letters", active(), deadLetters())
	}

	f.autoDisable()
	both := f.newKey(f.tenant, []string{"endpoints:manage", "attempts:replay"})
	f.wantOK(path, both, `{"replay":true}`, enabled("2"))
	if active() != 1 || deadLetters() != 0 {
		t.Fatalf("enable with replay: active %d, %d dead letters", active(), deadLetters())
	}
	f.wantOK(path, f.key, "", enabled("0")) // healthy already
}

// The endpoint stays enabled when the replay after it fails, so the workers are
// woken anyway.
func TestEnableNotifiesWhenReplayFails(t *testing.T) {
	f := setup(t)
	f.deadLetter(time.Hour)
	f.autoDisable()
	f.exec(`CREATE FUNCTION test_refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected'; END $$`)
	defer f.exec("DROP FUNCTION test_refuse CASCADE")
	f.exec("CREATE TRIGGER test_refuse BEFORE UPDATE ON delivery_attempts EXECUTE FUNCTION test_refuse()")

	r := f.do("POST", "/v1/endpoints/"+f.ep.String()+"/enable", f.key, []byte(`{"replay":true}`))
	if r.status != http.StatusInternalServerError || f.notified.Load() != 1 {
		t.Fatalf("status %d, notified %d times", r.status, f.notified.Load())
	}
	if n := f.int("SELECT count(*) FROM endpoints WHERE id = $1 AND is_active", f.ep); n != 1 {
		t.Fatal("endpoint not enabled")
	}
}
