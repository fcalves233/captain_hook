package store

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

// 1. At most max_concurrency attempts of an endpoint are in flight.
func TestClaimBudget(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 3)
	d.attempts(tn, ep, 10, time.Minute)

	got := d.claim(32, nil)
	if len(got) != 3 {
		t.Fatalf("claimed %d, want 3", len(got))
	}
	for _, c := range got {
		if c.EndpointID != ep || c.TenantID != tn || c.AttemptCount != 1 || c.LeaseSeq != 1 || c.MaxAttempts != 15 {
			t.Fatalf("claimed %+v", c)
		}
	}
	if n := len(d.claim(32, nil)); n != 0 {
		t.Fatalf("claimed %d over budget", n)
	}
	d.exec("UPDATE delivery_attempts SET status = 'delivered' WHERE id = $1", got[0].AttemptID)
	if n := len(d.claim(32, nil)); n != 1 {
		t.Fatalf("claimed %d after one delivery, want 1", n)
	}
}

// 2. Half-open endpoints get a single probe; open, and inactive ones nothing.
func TestClaimBreakerStates(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	ep := d.endpoint(tn, 8)
	d.attempts(tn, ep, 5, time.Minute)

	d.exec("UPDATE endpoints SET consecutive_failures = 10, disabled_until = NOW() + interval '1 minute' WHERE id = $1", ep)
	if n := len(d.claim(32, nil)); n != 0 {
		t.Fatalf("open: claimed %d", n)
	}
	d.exec("UPDATE endpoints SET disabled_until = NOW() - interval '1 second' WHERE id = $1", ep)
	if n := len(d.claim(32, nil)); n != 1 {
		t.Fatalf("half-open: claimed %d, want 1", n)
	}
	if n := len(d.claim(32, nil)); n != 0 {
		t.Fatalf("half-open with a probe in flight: claimed %d", n)
	}
	d.exec("UPDATE endpoints SET consecutive_failures = 0, disabled_until = NULL, is_active = false WHERE id = $1", ep)
	if n := len(d.claim(32, nil)); n != 0 {
		t.Fatalf("inactive: claimed %d", n)
	}
}

// 3 and 8. One endpoint's 100k older rows never hide another tenant's work, and
// the claim never scans the whole table.
func TestClaimNoHeadOfLineBlocking(t *testing.T) {
	d := newDB(t)
	ta, tb := d.tenant(), d.tenant()
	backlog, healthy := d.endpoint(ta, 8), d.endpoint(tb, 8)
	d.attempts(ta, backlog, 100_000, time.Hour)
	d.attempts(tb, healthy, 1, time.Second)
	d.exec("ANALYZE")

	tests := []struct {
		name      string
		setup     string // run with $1 = backlog endpoint
		maxRounds int
		first     int // rows of the backlogged endpoint in the first claim
	}{
		{"ready", "", 1, 8},
		{"at capacity", `UPDATE delivery_attempts SET status = 'in_flight', locked_until = NOW() + interval '1 minute'
			WHERE id IN (SELECT id FROM delivery_attempts WHERE endpoint_id = $1 LIMIT 8)`, 1, 0},
		{"breaker open", "UPDATE endpoints SET consecutive_failures = 10, disabled_until = NOW() + interval '1 hour' WHERE id = $1", 1, 0},
		{"paused", "UPDATE endpoints SET is_active = false WHERE id = $1", 1, 0},
		{"max concurrency 64", "UPDATE endpoints SET max_concurrency = 64 WHERE id = $1", 3, 32},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d.exec("UPDATE delivery_attempts SET status = 'pending', attempt_count = 0, locked_by = NULL, locked_until = NULL WHERE status <> 'pending'")
			d.exec("UPDATE endpoints SET is_active = true, consecutive_failures = 0, disabled_until = NULL, max_concurrency = 8")
			if tt.setup != "" {
				d.exec(tt.setup, backlog)
			}
			for round := 1; round <= tt.maxRounds; round++ {
				got := perEndpoint(d.claim(32, nil))
				if round == 1 && got[backlog] != tt.first {
					t.Fatalf("first claim took %d backlog rows, want %d", got[backlog], tt.first)
				}
				if got[healthy] == 1 {
					return
				}
			}
			t.Fatalf("healthy endpoint not served within %d claim(s)", tt.maxRounds)
		})
	}

	t.Run("plan", func(t *testing.T) {
		d.exec("UPDATE delivery_attempts SET status = 'pending', locked_until = NULL WHERE status <> 'pending'")
		d.exec("ANALYZE")
		p := ClaimParams{WorkerID: "w", Batch: 32, Lease: 30 * time.Second, BreakerThreshold: 10}
		ids, caps := p.capArgs()
		rows, err := d.st.Pool.Query(t.Context(), "EXPLAIN "+claimSQL, p.Batch, p.WorkerID, p.Lease.Seconds(), p.BreakerThreshold, ids, caps)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var plan strings.Builder
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				t.Fatal(err)
			}
			plan.WriteString(line + "\n")
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(plan.String(), "delivery_attempts") || strings.Contains(plan.String(), "Seq Scan on delivery_attempts") {
			t.Fatalf("unexpected plan:\n%s", plan.String())
		}
	})
}

// 4. A tenant with 50 busy endpoints can't crowd out a tenant with one.
func TestClaimTenantRoundRobin(t *testing.T) {
	d := newDB(t)
	ta, tb := d.tenant(), d.tenant()
	for range 50 {
		d.attempts(ta, d.endpoint(ta, 8), 20, time.Hour)
	}
	epB := d.endpoint(tb, 8)
	d.attempts(tb, epB, 5, time.Second)
	d.exec("ANALYZE")

	got := d.claim(32, nil)
	if len(got) != 32 {
		t.Fatalf("claimed %d, want a full batch", len(got))
	}
	if n := perEndpoint(got)[epB]; n != 5 {
		t.Fatalf("tenant B got %d of its 5 rows", n)
	}
}

// A saturated worker claims one freed slot at a time. The slot goes to the
// tenant with fewer attempts in flight, however old the other one's backlog is.
// In-flight attempts count even on endpoints with nothing left in the queue.
func TestClaimFreedSlot(t *testing.T) {
	d := newDB(t)
	ta, tb := d.tenant(), d.tenant()
	drained := d.endpoint(ta, 64)
	for range 3 {
		d.inFlight(ta, drained)
	}
	for range 20 {
		d.attempts(ta, d.endpoint(ta, 8), 5, time.Hour)
	}
	d.attempts(tb, d.endpoint(tb, 8), 5, time.Second)

	var got []uuid.UUID
	for range 5 {
		c := d.claim(1, nil)
		if len(c) != 1 {
			t.Fatalf("claimed %d, want 1", len(c))
		}
		got = append(got, c[0].TenantID)
	}
	// B catches up to A's 3, then the tie goes to the older backlog.
	if want := []uuid.UUID{tb, tb, tb, ta, tb}; !slices.Equal(got, want) {
		t.Fatalf("freed slots went to %v, want %v (A = %v)", got, want, ta)
	}
}

// 5. Endpoints with a single due row still fill the batch.
func TestClaimFullBatch(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	for range 100 {
		d.attempts(tn, d.endpoint(tn, 8), 1, time.Minute)
	}
	if n := len(d.claim(32, nil)); n != 32 {
		t.Fatalf("claimed %d, want 32", n)
	}
}

// 6. Claim caps limit only the endpoints they name.
func TestClaimCaps(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	three, zero, free := d.endpoint(tn, 8), d.endpoint(tn, 8), d.endpoint(tn, 8)
	for _, ep := range []uuid.UUID{three, zero, free} {
		d.attempts(tn, ep, 10, time.Minute)
	}
	got := perEndpoint(d.claim(32, map[uuid.UUID]int{three: 3, zero: 0}))
	if got[three] != 3 || got[zero] != 0 || got[free] != 8 {
		t.Fatalf("claimed %d / %d / %d, want 3 / 0 / 8", got[three], got[zero], got[free])
	}
}

// 7. Eight workers racing for 10,000 attempts never claim one twice.
func TestNoDuplicateClaims(t *testing.T) {
	d := newDB(t)
	tn := d.tenant()
	const total = 10_000
	for range 10 {
		d.attempts(tn, d.endpoint(tn, 100_000), total/10, time.Minute)
	}
	d.exec("ANALYZE")

	type key struct {
		id  uuid.UUID
		seq int64
	}
	var mu sync.Mutex
	seen := make(map[key]int, total)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				c, err := d.st.Claim(ctx, ClaimParams{WorkerID: "w" + strconv.Itoa(i), Batch: 32, Lease: 5 * time.Minute, BreakerThreshold: 10})
				if err != nil {
					errs <- err
					return
				}
				mu.Lock()
				for _, x := range c {
					seen[key{x.AttemptID, x.LeaseSeq}]++
				}
				done := len(c) == 0 && len(seen) >= total
				mu.Unlock()
				if done { // an empty claim alone may only mean the others hold the locks
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if len(seen) != total {
		t.Fatalf("claimed %d distinct (attempt, lease_seq), want %d", len(seen), total)
	}
	for k, n := range seen {
		if n != 1 {
			t.Fatalf("%v claimed %d times", k, n)
		}
	}
}
