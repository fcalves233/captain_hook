package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// deadLetters queues n dead letters created age ago on an endpoint.
func (d *db) deadLetters(tenant, endpoint uuid.UUID, n int, age time.Duration) {
	d.t.Helper()
	d.attempts(tenant, endpoint, n, age)
	d.exec(`UPDATE delivery_attempts SET status = 'dead_letter', attempt_count = 15, lease_seq = 15, last_http_status = 503,
		last_error = 'retries exhausted: HTTP 503', created_at = next_attempt_at, updated_at = NOW()
		WHERE endpoint_id = $1 AND status = 'pending'`, endpoint)
}

func (d *db) attemptID(endpoint uuid.UUID) uuid.UUID {
	d.t.Helper()
	var id uuid.UUID
	if err := d.st.Pool.QueryRow(d.t.Context(), "SELECT id FROM delivery_attempts WHERE endpoint_id = $1 LIMIT 1", endpoint).Scan(&id); err != nil {
		d.t.Fatal(err)
	}
	return id
}

const replayedCount = `SELECT count(*) FROM delivery_attempts WHERE endpoint_id = $1 AND status = 'pending' AND attempt_count = 0
	AND next_attempt_at > NOW() - interval '1 minute' AND next_attempt_at <= NOW() AND last_error IS NULL AND last_http_status IS NULL
	AND locked_by IS NULL AND locked_until IS NULL AND lease_seq = 15`

func TestReplayAttempt(t *testing.T) {
	d := newDB(t)
	tn, other := d.tenant(), d.tenant()
	ep := d.endpoint(tn, 8)
	d.deadLetters(tn, ep, 1, time.Hour)
	id := d.attemptID(ep)
	want := func(tenant, attempt uuid.UUID, err error) {
		t.Helper()
		if got := d.st.ReplayAttempt(t.Context(), tenant, attempt); !errors.Is(got, err) {
			t.Fatalf("got %v, want %v", got, err)
		}
	}

	want(tn, uuid.New(), ErrNotFound)
	want(other, id, ErrNotFound)
	d.exec("UPDATE endpoints SET is_active = false, deleted_at = NOW() WHERE id = $1", ep)
	want(tn, id, ErrNotFound)
	d.exec("UPDATE endpoints SET deleted_at = NULL, auto_disabled_at = NOW() WHERE id = $1", ep)
	want(tn, id, ErrEndpointDisabled)
	d.exec("UPDATE delivery_attempts SET status = 'delivered'")
	want(tn, id, ErrEndpointDisabled) // checked before the attempt's status
	d.exec("UPDATE endpoints SET auto_disabled_at = NULL WHERE id = $1", ep)
	want(tn, id, ErrNotDeadLetter)

	d.exec("UPDATE delivery_attempts SET status = 'dead_letter'")
	want(tn, id, nil) // the endpoint is manually paused now, which is allowed
	if n := d.int(replayedCount, ep); n != 1 {
		t.Fatalf("attempt not reset: %+v", d.attempt(id))
	}
	want(tn, id, ErrNotDeadLetter)
}

func TestReplayEndpoint(t *testing.T) {
	d := newDB(t)
	tn, otherTenant := d.tenant(), d.tenant()
	ep, otherEp, foreign := d.endpoint(tn, 8), d.endpoint(tn, 8), d.endpoint(otherTenant, 8)
	d.deadLetters(tn, ep, 3, 2*time.Hour)
	d.deadLetters(tn, otherEp, 1, 2*time.Hour)
	d.deadLetters(otherTenant, foreign, 1, 2*time.Hour)
	d.attempts(tn, ep, 2, time.Hour)
	d.exec("UPDATE delivery_attempts SET status = 'delivered' WHERE endpoint_id = $1 AND status = 'pending'", ep)
	replay := func(tenant, endpoint uuid.UUID, since *time.Time, wantN int64, wantErr error) {
		t.Helper()
		if n, err := d.st.ReplayEndpoint(t.Context(), tenant, endpoint, since); n != wantN || !errors.Is(err, wantErr) {
			t.Fatalf("replayed %d, %v; want %d, %v", n, err, wantN, wantErr)
		}
	}

	replay(tn, uuid.New(), nil, 0, ErrNotFound)
	replay(otherTenant, ep, nil, 0, ErrNotFound)
	d.exec("UPDATE endpoints SET is_active = false, deleted_at = NOW() WHERE id = $1", ep)
	replay(tn, ep, nil, 0, ErrNotFound)
	d.exec("UPDATE endpoints SET deleted_at = NULL, auto_disabled_at = NOW() WHERE id = $1", ep)
	replay(tn, ep, nil, 0, ErrEndpointDisabled)
	d.exec("UPDATE endpoints SET auto_disabled_at = NULL WHERE id = $1", ep) // still paused: allowed

	// One of the three is newer than the bound.
	d.exec("UPDATE delivery_attempts SET created_at = NOW() WHERE id = (SELECT id FROM delivery_attempts WHERE endpoint_id = $1 AND status = 'dead_letter' LIMIT 1)", ep)
	since := time.Now().Add(-time.Hour)
	replay(tn, ep, &since, 1, nil)
	replay(tn, ep, nil, 2, nil)
	replay(tn, ep, nil, 0, nil)
	if n := d.int(replayedCount, ep); n != 3 {
		t.Fatalf("%d attempts reset, want 3", n)
	}
	if n := d.int("SELECT count(*) FROM delivery_attempts WHERE endpoint_id = $1 AND status = 'delivered'", ep); n != 2 {
		t.Fatal("a delivered attempt was touched")
	}
	if n := d.int("SELECT count(*) FROM delivery_attempts WHERE status = 'dead_letter' AND endpoint_id <> $1", ep); n != 2 {
		t.Fatal("another endpoint's dead letter was replayed")
	}
}

func TestReplayEndpointBatches(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	d.deadLetters(tn, ep, deadLetterBatch+1, time.Hour)
	if n, err := d.st.ReplayEndpoint(t.Context(), tn, ep, nil); err != nil || n != deadLetterBatch+1 {
		t.Fatalf("replayed %d, %v", n, err)
	}
	if n := d.int(replayedCount, ep); n != deadLetterBatch+1 {
		t.Fatalf("%d reset", n)
	}
}

func TestEnableEndpoint(t *testing.T) {
	d := newDB(t)
	tn, other := d.tenant(), d.tenant()
	ep := d.endpoint(tn, 8)
	d.exec(`UPDATE endpoints SET is_active = false, auto_disabled_at = NOW(), disabled_reason = 'r', consecutive_failures = 12,
		failing_since = NOW(), disabled_until = NOW(), breaker_trips = 3 WHERE id = $1`, ep)
	for _, tt := range [][2]uuid.UUID{{tn, uuid.New()}, {other, ep}} {
		if err := d.st.EnableEndpoint(t.Context(), tt[0], tt[1]); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err %v", err)
		}
	}
	for range 2 { // idempotent: the second call finds a healthy endpoint
		if err := d.st.EnableEndpoint(t.Context(), tn, ep); err != nil {
			t.Fatal(err)
		}
		e := d.ep(ep)
		if !e.Active || e.AutoDisabled != nil || e.Reason != nil || e.Failures != 0 || e.FailingSince != nil || e.Until != nil || e.Trips != 0 {
			t.Fatalf("endpoint %+v", e)
		}
	}
	d.exec("UPDATE endpoints SET is_active = false, deleted_at = NOW() WHERE id = $1", ep)
	if err := d.st.EnableEndpoint(t.Context(), tn, ep); !errors.Is(err, ErrNotFound) {
		t.Fatalf("soft-deleted: %v", err)
	}
}

func TestAutoDisableThenEnableWithReplay(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	d.attempts(tn, ep, 4, time.Minute)
	d.exec("UPDATE endpoints SET consecutive_failures = 9, failing_since = NOW() - interval '6 days' WHERE id = $1", ep)
	if res := d.fail(tn, ep, testPolicy); !res.AutoDisabled {
		t.Fatalf("result %+v", res)
	}
	if err := d.st.EnableEndpoint(t.Context(), tn, ep); err != nil {
		t.Fatal(err)
	}
	if n, err := d.st.ReplayEndpoint(t.Context(), tn, ep, nil); err != nil || n != 5 {
		t.Fatalf("replayed %d, %v", n, err)
	}
	if n := d.int("SELECT count(*) FROM delivery_attempts WHERE endpoint_id = $1 AND status = 'pending'", ep); n != 5 {
		t.Fatalf("%d pending, want 5", n)
	}
}

func TestReplaysDontDeadlock(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	d.deadLetters(tn, ep, 400, time.Hour)
	rows, err := d.st.Pool.Query(t.Context(), "SELECT id FROM delivery_attempts")
	if err != nil {
		t.Fatal(err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, 1000)
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := i; k < len(ids); k += 8 {
				if i%2 == 0 && k%5 == 0 {
					if _, err := d.st.ReplayEndpoint(ctx, tn, ep, nil); err != nil {
						errs <- err
					}
					// Refill, so that there is always something to replay.
					if _, err := d.st.Pool.Exec(ctx, "UPDATE delivery_attempts SET status = 'dead_letter' WHERE id = $1", ids[k]); err != nil {
						errs <- err
					}
				}
				if err := d.st.ReplayAttempt(ctx, tn, ids[k]); err != nil && !errors.Is(err, ErrNotDeadLetter) {
					errs <- err
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

// A replay must neither wait for nor deadlock with a result being recorded.
func TestReplayDuringRecord(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	c := d.inFlight(tn, ep)
	status := 410

	updated, resume := make(chan struct{}), make(chan struct{})
	recorded := make(chan error, 1)
	go func() {
		recorded <- d.st.InTx(t.Context(), func(tx pgx.Tx) error {
			if _, err := tx.Exec(t.Context(), recordFailureSQL, c.AttemptID, c.LeaseSeq, "dead_letter", 0.0, &status, "HTTP 410"); err != nil {
				return err
			}
			close(updated)
			<-resume
			var res RecordResult
			return breakerFailure(t.Context(), tx, c, *testPolicy, &res)
		})
	}()
	select {
	case <-updated:
	case err := <-recorded:
		t.Fatalf("record: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err := d.st.ReplayAttempt(ctx, tn, c.AttemptID)
	close(resume)
	if !errors.Is(err, ErrNotDeadLetter) {
		t.Errorf("replay during record: %v", err)
	}
	if err := <-recorded; err != nil {
		t.Fatalf("record: %v", err)
	}
	if a := d.attempt(c.AttemptID); a.Status != "dead_letter" || d.ep(ep).Failures != 1 {
		t.Fatalf("attempt %+v", a)
	}
}

// While a replay batch is still uncommitted, neither recording a failure of the
// same endpoint nor ingest's foreign-key check waits for it. Recorders hold a
// pool connection, so waiting would stall the worker for every tenant.
func TestReplayBlocksNothing(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	d.deadLetters(tn, ep, 3, time.Hour)
	c := d.inFlight(tn, ep)
	ev := uuid.Must(uuid.NewV7())
	if _, err := InsertEvent(t.Context(), d.st.Pool, NewEvent{ID: ev, TenantID: tn, RequestHash: []byte{0}, EventType: "t", PayloadRaw: []byte("{}"), OccurredAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	err := d.st.InTx(t.Context(), func(tx pgx.Tx) error {
		if n, err := replayBatch(t.Context(), tx, tn, ep, nil, time.Now().Add(time.Hour)); err != nil || n != 3 {
			t.Errorf("replayed %d, %v", n, err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		if _, err := d.st.RecordFailure(ctx, c, FailureUpdate{NextStatus: "retrying", LastError: "HTTP 503", Breaker: testPolicy}, LogEntry{AttemptNumber: 1}); err != nil {
			t.Errorf("record during a replay: %v", err)
		}
		if n, err := FanOut(ctx, d.st.Pool, ev, tn, "t"); err != nil || n != 1 {
			t.Errorf("fan-out during a replay: %d, %v", n, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := d.ep(ep).Failures; n != 1 {
		t.Fatalf("%d failures counted, want 1", n)
	}
}

// Attempts that fail again while a replay runs aren't picked up a second time,
// so a replay against a broken endpoint ends.
func TestReplayCutoff(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	d.deadLetters(tn, ep, 3, time.Hour)
	var cutoff time.Time
	if err := d.st.Pool.QueryRow(t.Context(), replayCutoffSQL).Scan(&cutoff); err != nil {
		t.Fatal(err)
	}
	for i, want := range []int64{3, 0} {
		var n int64
		err := d.st.InTx(t.Context(), func(tx pgx.Tx) (err error) {
			n, err = replayBatch(t.Context(), tx, tn, ep, nil, cutoff)
			return err
		})
		if err != nil || n != want {
			t.Fatalf("batch %d replayed %d (%v), want %d", i+1, n, err, want)
		}
		d.exec("UPDATE delivery_attempts SET status = 'dead_letter', updated_at = NOW() WHERE status = 'pending'")
	}
}

// A repeated replay waits for an unfinished batch instead of skipping its rows,
// so it restores them if that batch rolls back.
func TestReplayAfterInterruptedReplay(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	d.deadLetters(tn, ep, 3, time.Hour)

	type result struct {
		n   int64
		err error
	}
	done := make(chan result, 1)
	interrupted := errors.New("interrupted")
	err := d.st.InTx(t.Context(), func(tx pgx.Tx) error {
		if n, err := replayBatch(t.Context(), tx, tn, ep, nil, time.Now().Add(time.Hour)); err != nil || n != 3 {
			return fmt.Errorf("replayed %d: %w", n, err)
		}
		go func() {
			n, err := d.st.ReplayEndpoint(t.Context(), tn, ep, nil)
			done <- result{n, err}
		}()
		select {
		case r := <-done:
			return fmt.Errorf("the second replay didn't wait: replayed %d, err %w", r.n, r.err)
		case <-time.After(300 * time.Millisecond):
			return interrupted
		}
	})
	if !errors.Is(err, interrupted) {
		t.Fatal(err)
	}
	if r := <-done; r.err != nil || r.n != 3 {
		t.Fatalf("replayed %d (%v), want 3", r.n, r.err)
	}
}

// An enable waits for a sweep that is already running, so the replay after it
// restores everything that sweep dead-lettered.
func TestEnableDuringSweep(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	d.attempts(tn, ep, 20, time.Minute)
	d.exec("UPDATE endpoints SET is_active = false, auto_disabled_at = NOW() WHERE id = $1", ep)

	type result struct {
		n   int64
		err error
	}
	done := make(chan result, 1)
	err := d.st.InTx(t.Context(), func(tx pgx.Tx) error {
		if tag, err := tx.Exec(t.Context(), sweepAutoDisabledSQL, SweepAutoDisabledBatch); err != nil || tag.RowsAffected() != 20 {
			return fmt.Errorf("swept %d: %w", tag.RowsAffected(), err)
		}
		go func() {
			if err := d.st.EnableEndpoint(t.Context(), tn, ep); err != nil {
				done <- result{0, err}
				return
			}
			n, err := d.st.ReplayEndpoint(t.Context(), tn, ep, nil)
			done <- result{n, err}
		}()
		select {
		case r := <-done:
			return fmt.Errorf("enable didn't wait for the sweep: replayed %d, err %w", r.n, r.err)
		case <-time.After(300 * time.Millisecond):
			return nil
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if r := <-done; r.err != nil || r.n != 20 {
		t.Fatalf("replayed %d (%v), want 20", r.n, r.err)
	}
}

// The reverse order: a sweep neither waits for an enable in progress nor
// touches its queue.
func TestSweepDuringEnable(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	d.attempts(tn, ep, 20, time.Minute)
	d.exec("UPDATE endpoints SET is_active = false, auto_disabled_at = NOW() WHERE id = $1", ep)
	err := d.st.InTx(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), enableEndpointSQL, ep, tn); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		if n, err := d.st.SweepAutoDisabled(ctx); err != nil || n != 0 {
			t.Errorf("swept %d, %v", n, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
