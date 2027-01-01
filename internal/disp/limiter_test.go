package disp

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
)

// fakeClock is an injected clock; the tests that use it are single-threaded.
type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func clockedLimiters(maxWait time.Duration) (*limiters, *fakeClock) {
	c := &fakeClock{t: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)}
	l := newLimiters(maxWait)
	l.now = c.now
	return l, c
}

// idle registers an endpoint and lets its only job give up, so that nothing is
// queued and no token is used.
func idle(t *testing.T, l *limiters, id uuid.UUID, rps, conc int) *limiterEntry {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	e := l.Enqueue(id, rps, conc)
	if _, err := e.Acquire(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Acquire on a done context: %v", err)
	}
	return e
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func wantRate(t *testing.T, e *limiterEntry, limit float64, burst int) {
	t.Helper()
	if got := float64(e.lim.Limit()); !near(got, limit) || e.lim.Burst() != burst {
		t.Fatalf("limit %v burst %d, want %v and %d", got, e.lim.Burst(), limit, burst)
	}
}

func TestLimiterRateSplit(t *testing.T) {
	l, _ := clockedLimiters(5 * time.Second)
	l.SetLive(3)
	a, b := idle(t, l, uuid.New(), 30, 8), idle(t, l, uuid.New(), 1, 8)
	wantRate(t, a, 10, 10)
	wantRate(t, b, 1.0/3, 1)
	l.SetLive(2)
	wantRate(t, a, 15, 15)
	wantRate(t, b, 0.5, 1)
	l.SetLive(0) // never below one worker
	if l.Live() != 1 {
		t.Fatalf("live %d", l.Live())
	}
	wantRate(t, a, 30, 30)

	// A changed rate applies to the existing entry.
	id := uuid.New()
	e := idle(t, l, id, 10, 8)
	if idle(t, l, id, 20, 8) != e {
		t.Fatal("a second entry was created")
	}
	wantRate(t, e, 20, 20)
}

func TestLimiter429(t *testing.T) {
	l, clock := clockedLimiters(5 * time.Second)
	e := idle(t, l, uuid.New(), 16, 8)
	for range 8 {
		e.On429()
		clock.advance(100 * time.Millisecond)
	}
	if e.factor != 0.5 {
		t.Fatalf("one burst: factor %v, want 0.5", e.factor)
	}
	wantRate(t, e, 8, 16)
	for range 10 {
		clock.advance(2 * time.Second)
		e.On429()
	}
	if e.factor != 1.0/16 {
		t.Fatalf("floor: factor %v, want 1/16", e.factor)
	}
	wantRate(t, e, 1, 16)

	// +0.1 per quiet minute.
	factorAfter := func(d time.Duration, want float64) {
		t.Helper()
		clock.advance(d)
		l.Caps() // evaluates the recovery that is due
		if !near(e.factor, want) {
			t.Fatalf("factor %v, want %v", e.factor, want)
		}
	}
	factorAfter(59*time.Second, 0.0625)
	factorAfter(time.Second, 0.1625)
	factorAfter(2*time.Minute, 0.3625)

	// Every 429 restarts the recovery clock, even one that doesn't halve.
	clock.advance(30 * time.Second)
	e.On429()
	clock.advance(500 * time.Millisecond)
	e.On429()
	factorAfter(59800*time.Millisecond, 0.3625/2)
	factorAfter(200*time.Millisecond, 0.3625/2+0.1)
	factorAfter(time.Hour, 1)
}

func TestLimiterAcquireTooSlow(t *testing.T) {
	l := newLimiters(200 * time.Millisecond)
	id := uuid.New()
	release, err := l.Enqueue(id, 1, 8).Acquire(t.Context()) // takes the only token
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	e := l.Enqueue(id, 1, 8)
	before := e.lim.Tokens()
	start := time.Now()
	if _, err := e.Acquire(t.Context()); !errors.Is(err, errQueueWait) {
		t.Fatalf("err %v", err)
	}
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Fatalf("waited %v before failing", d)
	}
	if after := e.lim.Tokens(); after < before {
		t.Fatalf("tokens went from %v to %v", before, after)
	}
	if len(e.sem) != 1 || e.queued != 0 || e.held != 1 {
		t.Fatalf("slots %d queued %d held %d, want 1 0 1", len(e.sem), e.queued, e.held)
	}
}

func TestLimiterAcquireSlotTimeout(t *testing.T) {
	l := newLimiters(50 * time.Millisecond)
	id := uuid.New()
	release, err := l.Enqueue(id, 1000, 1).Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	e := l.Enqueue(id, 1000, 1)
	if _, err := e.Acquire(t.Context()); !errors.Is(err, errQueueWait) {
		t.Fatalf("err %v", err)
	}
	release()
	release() // a second call is harmless
	if len(e.sem) != 0 || e.queued != 0 || e.held != 0 {
		t.Fatalf("slots %d queued %d held %d, want none", len(e.sem), e.queued, e.held)
	}
}

func TestLimiterAcquireCancelled(t *testing.T) {
	l := newLimiters(time.Minute)
	id := uuid.New()
	release, err := l.Enqueue(id, 1, 8).Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	release()
	e := l.Enqueue(id, 1, 8)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { _, err := e.Acquire(ctx); done <- err }()
	time.Sleep(50 * time.Millisecond) // let it start waiting for the token, about 1s away
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Acquire ignored the cancelled context")
	}
	if len(e.sem) != 0 || e.queued != 0 || e.held != 0 || e.lim.Tokens() < 0 {
		t.Fatalf("slots %d queued %d held %d tokens %v", len(e.sem), e.queued, e.held, e.lim.Tokens())
	}
}

func TestLimiterCaps(t *testing.T) {
	l, _ := clockedLimiters(5 * time.Second)
	slow, fast := uuid.New(), uuid.New()
	idle(t, l, slow, 1, 8)
	idle(t, l, fast, 100, 8)
	caps := l.Caps()
	if c, ok := caps[slow]; !ok || c != 5 {
		t.Fatalf("slow cap %d (%v), want 5", c, ok)
	}
	if c, ok := caps[fast]; ok {
		t.Fatalf("fast endpoint capped at %d", c)
	}
	for range 5 {
		l.Enqueue(slow, 1, 8)
	}
	if c, ok := l.Caps()[slow]; !ok || c != 0 {
		t.Fatalf("cap with 5 queued: %d (%v), want 0", c, ok)
	}
}

func TestLimiterConcurrencyChange(t *testing.T) {
	l := newLimiters(50 * time.Millisecond)
	id := uuid.New()
	acquire := func(conc int) (func(), error) { return l.Enqueue(id, 1000, conc).Acquire(t.Context()) }
	var old []func()
	for range 3 {
		r, err := acquire(3)
		if err != nil {
			t.Fatal(err)
		}
		old = append(old, r)
	}
	r, err := acquire(1)
	if err != nil {
		t.Fatalf("new semaphore is full: %v", err)
	}
	if _, err := acquire(1); !errors.Is(err, errQueueWait) {
		t.Fatalf("second slot of a size-1 semaphore: %v", err)
	}
	for _, release := range old { // must neither block nor free the new slot
		release()
	}
	if _, err := acquire(1); !errors.Is(err, errQueueWait) {
		t.Fatalf("an old release freed a new slot: %v", err)
	}
	r()
	r, err = acquire(1)
	if err != nil {
		t.Fatal(err)
	}
	r()
}

func TestLimiterJanitor(t *testing.T) {
	l, clock := clockedLimiters(5 * time.Second)
	idleID, heldID, queuedID := uuid.New(), uuid.New(), uuid.New()
	idle(t, l, idleID, 10, 8)
	release, err := l.Enqueue(heldID, 10, 8).Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	l.Enqueue(queuedID, 10, 8)
	has := func(id uuid.UUID) bool { return l.entries[id] != nil }

	clock.advance(10 * time.Minute)
	l.Janitor()
	if !has(idleID) {
		t.Fatal("dropped after exactly 10 minutes")
	}
	clock.advance(time.Second)
	l.Janitor()
	if has(idleID) || !has(heldID) || !has(queuedID) {
		t.Fatalf("idle %v held %v queued %v, want false true true", has(idleID), has(heldID), has(queuedID))
	}
	release()
	clock.advance(11 * time.Minute)
	l.Janitor()
	if has(heldID) {
		t.Fatal("released entry never dropped")
	}
}
