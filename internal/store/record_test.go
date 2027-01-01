package store

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fcalves233/captain_hook/internal/breaker"
)

var testPolicy = &breaker.Policy{Threshold: 10, AutoDisableAfter: 120 * time.Hour}

// fail records one failed execution against the endpoint.
func (d *db) fail(tenant, endpoint uuid.UUID, p *breaker.Policy) RecordResult {
	d.t.Helper()
	return d.failClaimed(d.inFlight(tenant, endpoint), p)
}

func (d *db) failClaimed(c Claimed, p *breaker.Policy) RecordResult {
	d.t.Helper()
	status := 503
	res, err := d.st.RecordFailure(d.t.Context(), c,
		FailureUpdate{NextStatus: "retrying", Delay: time.Hour, HTTPStatus: &status, LastError: "HTTP 503", Breaker: p},
		LogEntry{AttemptNumber: c.AttemptCount, ResponseStatus: &status})
	if err != nil {
		d.t.Fatal(err)
	}
	return res
}

func (d *db) succeed(c Claimed) RecordResult {
	d.t.Helper()
	res, err := d.st.RecordSuccess(d.t.Context(), c, 200, LogEntry{AttemptNumber: c.AttemptCount})
	if err != nil {
		d.t.Fatal(err)
	}
	return res
}

func (d *db) wantOpenFor(ep uuid.UUID, seconds float64, trips int) {
	d.t.Helper()
	e := d.ep(ep)
	if e.OpenFor == nil || *e.OpenFor > seconds || *e.OpenFor < seconds-10 || e.Trips != trips {
		d.t.Fatalf("open for %v s with %d trips, want about %v s and %d", ptrVal(e.OpenFor), e.Trips, seconds, trips)
	}
}

func ptrVal(p *float64) any {
	if p == nil {
		return nil
	}
	return *p
}

// 1 and 2. Opens exactly at the threshold; stragglers don't extend it.
func TestBreakerOpensAtThreshold(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	for i := 1; i <= 9; i++ {
		if res := d.fail(tn, ep, testPolicy); res != (RecordResult{}) {
			t.Fatalf("failure %d: %+v", i, res)
		}
	}
	if e := d.ep(ep); e.Until != nil || e.Trips != 0 || e.Failures != 9 || e.FailingSince == nil {
		t.Fatalf("after 9: %+v", e)
	}
	if res := d.fail(tn, ep, testPolicy); res != (RecordResult{BreakerOpened: true}) {
		t.Fatalf("10th: %+v", res)
	}
	d.wantOpenFor(ep, 30, 1)
	opened := d.ep(ep)

	for range 5 {
		if res := d.fail(tn, ep, testPolicy); res.BreakerOpened {
			t.Fatal("a straggler re-opened the breaker")
		}
	}
	if e := d.ep(ep); !e.Until.Equal(*opened.Until) || e.Trips != 1 || e.Failures != 15 || !e.FailingSince.Equal(*opened.FailingSince) {
		t.Fatalf("after stragglers: %+v", e)
	}
}

// 3. Open periods double per trip, up to an hour.
func TestBreakerOpenPeriodsGrow(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	d.exec("UPDATE endpoints SET consecutive_failures = 9 WHERE id = $1", ep)
	probe := func() {
		t.Helper()
		d.exec("UPDATE endpoints SET disabled_until = NOW() - interval '1 second' WHERE id = $1", ep)
		if res := d.fail(tn, ep, testPolicy); !res.BreakerOpened {
			t.Fatalf("failed probe didn't re-open: %+v", res)
		}
	}
	d.fail(tn, ep, testPolicy)
	d.wantOpenFor(ep, 30, 1)
	probe()
	d.wantOpenFor(ep, 60, 2)
	probe()
	d.wantOpenFor(ep, 120, 3)
	d.exec("UPDATE endpoints SET breaker_trips = 20 WHERE id = $1", ep)
	probe()
	d.wantOpenFor(ep, 3600, 21)
}

// 4. A success closes the breaker, and writes nothing on a healthy endpoint.
func TestBreakerSuccessResets(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	d.exec(`UPDATE endpoints SET consecutive_failures = 12, failing_since = NOW() - interval '1 hour',
		disabled_until = NOW() - interval '1 second', breaker_trips = 2 WHERE id = $1`, ep)
	if res := d.succeed(d.inFlight(tn, ep)); res != (RecordResult{}) {
		t.Fatalf("result %+v", res)
	}
	healthy := d.ep(ep)
	if healthy.Failures != 0 || healthy.FailingSince != nil || healthy.Until != nil || healthy.Trips != 0 {
		t.Fatalf("not reset: %+v", healthy)
	}
	d.succeed(d.inFlight(tn, ep))
	if e := d.ep(ep); !e.UpdatedAt.Equal(healthy.UpdatedAt) {
		t.Fatal("a success wrote to a healthy endpoint's row")
	}
}

// 5. No policy, or a lost lease: the endpoint row stays as it was.
func TestBreakerUntouched(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	d.exec("UPDATE endpoints SET consecutive_failures = 9, failing_since = NOW() WHERE id = $1", ep)
	before := d.ep(ep)
	same := func(what string) {
		t.Helper()
		if e := d.ep(ep); !e.UpdatedAt.Equal(before.UpdatedAt) || e.Failures != 9 || e.Until != nil {
			t.Fatalf("%s changed the endpoint: %+v", what, e)
		}
	}
	if res := d.fail(tn, ep, nil); res != (RecordResult{}) {
		t.Fatalf("no policy: %+v", res)
	}
	same("no policy")

	stale := d.inFlight(tn, ep)
	d.exec("UPDATE delivery_attempts SET lease_seq = lease_seq + 1 WHERE id = $1", stale.AttemptID)
	if res := d.failClaimed(stale, testPolicy); res != (RecordResult{LeaseLost: true}) {
		t.Fatalf("lost failure: %+v", res)
	}
	same("lost failure")
	if res := d.succeed(stale); res != (RecordResult{LeaseLost: true}) {
		t.Fatalf("lost success: %+v", res)
	}
	same("lost success")
	if n := d.int("SELECT count(*) FROM delivery_logs WHERE attempt_id = $1 AND lease_lost", stale.AttemptID); n != 2 {
		t.Fatalf("%d lease_lost logs, want 2", n)
	}
}

// 6. Auto-disable after the window dead-letters the endpoint's queue only.
func TestAutoDisable(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep, other := d.endpoint(tn, 8), d.endpoint(tn, 8)
	d.attempts(tn, ep, 4, time.Minute)
	d.attempts(tn, other, 2, time.Minute)
	d.exec(`UPDATE delivery_attempts SET status = 'retrying', attempt_count = 1 WHERE id IN
		(SELECT id FROM delivery_attempts WHERE endpoint_id = $1 LIMIT 2)`, ep)
	d.exec("UPDATE endpoints SET consecutive_failures = 9, failing_since = NOW() - interval '6 days' WHERE id = $1", ep)

	// The attempt being recorded is in the queue too by then: 4 + 1.
	if res := d.fail(tn, ep, testPolicy); res != (RecordResult{BreakerOpened: true, AutoDisabled: true, DeadLettered: 5}) {
		t.Fatalf("result %+v", res)
	}
	e := d.ep(ep)
	if e.Active || e.AutoDisabled == nil || e.Reason == nil || !strings.HasPrefix(*e.Reason, "auto-disabled: failing continuously since ") {
		t.Fatalf("endpoint %+v", e)
	}
	if n := d.int("SELECT count(*) FROM delivery_attempts WHERE endpoint_id = $1 AND status = 'dead_letter' AND last_error = 'endpoint auto-disabled'", ep); n != 5 {
		t.Fatalf("%d dead letters, want 5", n)
	}
	if n := d.int("SELECT count(*) FROM delivery_attempts WHERE endpoint_id = $1 AND status = 'pending'", other); n != 2 || !d.ep(other).Active {
		t.Fatalf("the other endpoint was touched: %d pending", n)
	}
}

// 7. Two failures days apart don't disable a low-traffic endpoint.
func TestAutoDisableNeedsThreshold(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	d.exec("UPDATE endpoints SET consecutive_failures = 1, failing_since = NOW() - interval '6 days' WHERE id = $1", ep)
	if res := d.fail(tn, ep, testPolicy); res != (RecordResult{}) || !d.ep(ep).Active {
		t.Fatalf("result %+v, endpoint %+v", res, d.ep(ep))
	}
}

// 8. The transaction dead-letters one batch; the sweeper takes the rest.
func TestAutoDisableBatch(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	d.attempts(tn, ep, deadLetterBatch, time.Minute) // + the recorded one = 5,001
	d.exec("UPDATE endpoints SET consecutive_failures = 9, failing_since = NOW() - interval '6 days' WHERE id = $1", ep)
	if res := d.fail(tn, ep, testPolicy); !res.AutoDisabled || res.DeadLettered != deadLetterBatch {
		t.Fatalf("result %+v", res)
	}
	if n := d.int("SELECT count(*) FROM delivery_attempts WHERE endpoint_id = $1 AND status IN ('pending', 'retrying')", ep); n != 1 {
		t.Fatalf("%d left in the queue, want 1", n)
	}
}
