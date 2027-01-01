package main

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

// deadLetter inserts one dead letter created age ago and returns its id.
func (h *harness) deadLetter(tenant, endpoint string, age time.Duration) string {
	h.t.Helper()
	var id string
	err := h.pool.QueryRow(h.t.Context(), `
		WITH ev AS (
		    INSERT INTO events (tenant_id, request_hash, event_type, payload_raw, occurred_at)
		    VALUES ($1::uuid, '\x00', 't', '{}', NOW()) RETURNING id)
		INSERT INTO delivery_attempts (tenant_id, event_id, endpoint_id, status, attempt_count, created_at)
		SELECT $1::uuid, id, $2::uuid, 'dead_letter', 15, NOW() - $3::interval FROM ev RETURNING id::text`, tenant, endpoint, age).Scan(&id)
	if err != nil {
		h.t.Fatal(err)
	}
	return id
}

func (h *harness) wantExit(want int, args ...string) {
	h.t.Helper()
	if code, kv, stderr := h.run(args...); code != want || len(kv) != 0 {
		h.t.Errorf("%v: exit %d %v, want %d: %s", args, code, kv, want, stderr)
	}
}

func TestReplayAndEnable(t *testing.T) {
	h := newHarness(t)
	tenant := h.mustRun("tenant", "create", "--name", "acme")["tenant_id"]
	ep := h.mustRun("endpoint", "create", "--tenant", tenant, "--url", "https://example.com/")["endpoint_id"]
	delete(h.env, "CAPTAINHOOK_KEYS") // none of these commands needs it
	old, recent := h.deadLetter(tenant, ep, 2*time.Hour), h.deadLetter(tenant, ep, time.Minute)
	last := h.deadLetter(tenant, ep, 3*time.Hour)

	if kv := h.mustRun("attempt", "replay", "--tenant", tenant, "--attempt", old); len(kv) != 1 || kv["replayed"] != "1" {
		t.Fatalf("attempt replay: %v", kv)
	}
	h.wantExit(1, "attempt", "replay", "--tenant", tenant, "--attempt", old) // not a dead letter any more
	h.wantExit(1, "attempt", "replay", "--tenant", tenant, "--attempt", uuid.NewString())

	since := time.Now().Add(-time.Hour).Format(time.RFC3339)
	if kv := h.mustRun("endpoint", "replay", "--tenant", tenant, "--endpoint", ep, "--since", since); len(kv) != 1 || kv["replayed"] != "1" {
		t.Fatalf("endpoint replay --since: %v", kv)
	}
	if n := h.count("SELECT count(*) FROM delivery_attempts WHERE id = $1 AND status = 'pending'", recent); n != 1 {
		t.Fatal("--since replayed the wrong attempt")
	}

	const disable = "UPDATE endpoints SET is_active = false, auto_disabled_at = NOW()"
	if _, err := h.pool.Exec(t.Context(), disable); err != nil {
		t.Fatal(err)
	}
	h.wantExit(1, "endpoint", "replay", "--tenant", tenant, "--endpoint", ep)
	h.wantExit(1, "attempt", "replay", "--tenant", tenant, "--attempt", last)
	if kv := h.mustRun("endpoint", "enable", "--tenant", tenant, "--endpoint", ep); len(kv) != 2 || kv["endpoint_id"] != ep || kv["replayed"] != "0" {
		t.Fatalf("endpoint enable: %v", kv)
	}
	if n := h.count("SELECT count(*) FROM endpoints WHERE is_active AND auto_disabled_at IS NULL"); n != 1 {
		t.Fatal("endpoint not enabled")
	}
	if kv := h.mustRun("endpoint", "enable", "--tenant", tenant, "--endpoint", ep, "--replay"); kv["endpoint_id"] != ep || kv["replayed"] != "1" {
		t.Fatalf("endpoint enable --replay: %v", kv)
	}
	if n := h.count("SELECT count(*) FROM delivery_attempts WHERE status = 'pending'"); n != 3 {
		t.Fatalf("%d pending, want 3", n)
	}
	h.wantExit(1, "endpoint", "enable", "--tenant", tenant, "--endpoint", uuid.NewString())
	h.wantExit(1, "endpoint", "replay", "--tenant", uuid.NewString(), "--endpoint", ep)
}

func TestReplayUsage(t *testing.T) {
	h := newHarness(t)
	id := uuid.NewString()
	for _, args := range [][]string{
		{"attempt", "replay", "--tenant", id},
		{"attempt", "replay", "--attempt", id},
		{"attempt", "replay", "--tenant", id, "--attempt", "x"},
		{"endpoint", "replay", "--tenant", id},
		{"endpoint", "replay", "--tenant", "x", "--endpoint", id},
		{"endpoint", "replay", "--tenant", id, "--endpoint", id, "--since", "yesterday"},
		{"endpoint", "enable", "--endpoint", id},
		{"endpoint", "enable", "--tenant", id, "--endpoint", "x"},
	} {
		h.wantExit(2, args...)
	}
}
