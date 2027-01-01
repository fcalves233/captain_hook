package store

import (
	"testing"
	"time"
)

func (d *db) sweep(want int64) {
	d.t.Helper()
	n, err := d.st.SweepExpired(d.t.Context())
	if err != nil || n != want {
		d.t.Fatalf("swept %d (%v), want %d", n, err, want)
	}
}

// 1. Expired leases are re-queued, or dead-lettered when retries are exhausted.
func TestSweepExpired(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	expired, exhausted, live := d.inFlight(tn, ep), d.inFlight(tn, ep), d.inFlight(tn, ep)
	d.expire(expired.AttemptID)
	d.expire(exhausted.AttemptID)
	d.exec("UPDATE delivery_attempts SET attempt_count = max_attempts WHERE id = $1", exhausted.AttemptID)

	d.sweep(2)
	const msg = "lease expired (worker crashed or stalled)"
	if a := d.attempt(expired.AttemptID); a.Status != "retrying" || a.DueIn > 0 || a.LastError == nil || *a.LastError != msg ||
		a.Locked || a.LeaseSeq != 1 || a.Count != 1 {
		t.Fatalf("expired: %+v", a)
	}
	if a := d.attempt(exhausted.AttemptID); a.Status != "dead_letter" || a.LastError == nil || *a.LastError != msg || a.Locked || a.LeaseSeq != 1 {
		t.Fatalf("exhausted: %+v", a)
	}
	if a := d.attempt(live.AttemptID); a.Status != "in_flight" || !a.Locked {
		t.Fatalf("live lease: %+v", a)
	}
	d.sweep(0)
}

// 2. A stale write after a sweep is rejected, even if the same worker re-claimed.
func TestFencingAfterSweep(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	d.attempts(tn, d.endpoint(tn, 8), 1, time.Minute)
	first := d.claimOne()
	d.expire(first.AttemptID)
	d.sweep(1)
	second := d.claimOne()
	if second.AttemptID != first.AttemptID || second.LeaseSeq != first.LeaseSeq+1 {
		t.Fatalf("re-claim %+v after %+v", second, first)
	}
	before := d.attempt(first.AttemptID)
	if res := d.succeed(first); !res.LeaseLost {
		t.Fatalf("stale write accepted: %+v", res)
	}
	if a := d.attempt(first.AttemptID); a.Status != "in_flight" || a.LeaseSeq != before.LeaseSeq || !a.Locked || !a.UpdatedAt.Equal(before.UpdatedAt) {
		t.Fatalf("row changed: %+v", a)
	}
	if n := d.int("SELECT count(*) FROM delivery_logs WHERE attempt_id = $1 AND lease_lost", first.AttemptID); n != 1 {
		t.Fatalf("%d lease_lost logs, want 1", n)
	}
	if res := d.succeed(second); res.LeaseLost {
		t.Fatal("the current lease was rejected")
	}
}

// 3. Stragglers of auto-disabled endpoints only; a manual pause keeps its queue.
func TestSweepAutoDisabled(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	disabled, paused := d.endpoint(tn, 8), d.endpoint(tn, 8)
	d.attempts(tn, disabled, 2, time.Minute)
	d.attempts(tn, paused, 2, time.Minute)
	d.exec("UPDATE delivery_attempts SET status = 'retrying' WHERE id IN (SELECT min(id::text)::uuid FROM delivery_attempts GROUP BY endpoint_id)")
	d.exec("UPDATE endpoints SET is_active = false")
	d.exec("UPDATE endpoints SET auto_disabled_at = NOW() WHERE id = $1", disabled)

	n, err := d.st.SweepAutoDisabled(t.Context())
	if err != nil || n != 2 {
		t.Fatalf("swept %d, %v", n, err)
	}
	if n := d.int("SELECT count(*) FROM delivery_attempts WHERE endpoint_id = $1 AND status = 'dead_letter' AND last_error = 'endpoint auto-disabled'", disabled); n != 2 {
		t.Fatalf("%d dead letters, want 2", n)
	}
	if n := d.int("SELECT count(*) FROM delivery_attempts WHERE endpoint_id = $1 AND status IN ('pending', 'retrying')", paused); n != 2 {
		t.Fatalf("paused endpoint has %d queued, want 2", n)
	}
}

// 4. Release gives the attempt back uncounted.
func TestRelease(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	d.attempts(tn, d.endpoint(tn, 8), 1, time.Minute)
	release := func(c Claimed) bool {
		t.Helper()
		lost, err := d.st.Release(t.Context(), c)
		if err != nil {
			t.Fatal(err)
		}
		return lost
	}

	first := d.claimOne()
	if release(first) {
		t.Fatal("lease lost")
	}
	if a := d.attempt(first.AttemptID); a.Status != "pending" || a.Count != 0 || a.LeaseSeq != 1 || a.Locked || a.DueIn > 0 {
		t.Fatalf("first release: %+v", a)
	}
	second := d.claimOne() // claimable at once
	if second.LeaseSeq != 2 || second.AttemptCount != 1 {
		t.Fatalf("re-claim %+v", second)
	}
	if !release(first) {
		t.Fatal("a stale release was accepted")
	}
	if a := d.attempt(first.AttemptID); a.Status != "in_flight" || a.Count != 1 || a.LeaseSeq != 2 {
		t.Fatalf("stale release changed the row: %+v", a)
	}

	d.exec("UPDATE delivery_attempts SET attempt_count = 4 WHERE id = $1", second.AttemptID)
	release(second)
	if a := d.attempt(second.AttemptID); a.Status != "retrying" || a.Count != 3 || a.LeaseSeq != 2 {
		t.Fatalf("later release: %+v", a)
	}
}

// 5. Worker registry.
func TestWorkerRegistry(t *testing.T) {
	d := newDB(t)
	beat := func(id string, want int) {
		t.Helper()
		if live, err := d.st.Heartbeat(t.Context(), id); err != nil || live != want {
			t.Fatalf("heartbeat %s: live %d (%v), want %d", id, live, err, want)
		}
	}
	beat("a", 1)
	beat("b", 2)
	beat("a", 2)
	d.exec("UPDATE workers SET heartbeat_at = NOW() - interval '31 seconds' WHERE id = 'b'")
	beat("a", 1)
	if n := d.int("SELECT count(*) FROM workers"); n != 2 {
		t.Fatalf("%d rows, want b's kept", n)
	}
	d.exec("UPDATE workers SET heartbeat_at = NOW() - interval '11 minutes' WHERE id = 'b'")
	beat("a", 1)
	if n := d.int("SELECT count(*) FROM workers WHERE id = 'b'"); n != 0 {
		t.Fatal("b's row outlived 10 minutes")
	}
	beat("c", 2)
	if err := d.st.Deregister(t.Context(), "a"); err != nil {
		t.Fatal(err)
	}
	if n := d.int("SELECT count(*) FROM workers WHERE id = 'a'"); n != 0 || d.int("SELECT count(*) FROM workers") != 1 {
		t.Fatal("Deregister must remove its own row only")
	}
}
