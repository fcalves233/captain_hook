package disp

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/time/rate"
)

const (
	minFactor       = 1.0 / 16
	factorStep      = 0.1
	recoverEvery    = time.Minute // one step per minute without a 429
	halveEvery      = time.Second // a burst of concurrent 429s halves once
	limiterIdle     = 10 * time.Minute
	capWaitFraction = 0.8 // of maxWait: claim only what can start comfortably in time
)

var errQueueWait = errors.New("queue wait exceeded")

// limiters is the per-endpoint registry of rate limits and concurrency slots
// (SPEC §5.3). One mutex guards the map and every entry's fields; it is never
// held while waiting.
type limiters struct {
	maxWait time.Duration
	now     func() time.Time

	mu      sync.Mutex
	entries map[uuid.UUID]*limiterEntry
	live    int
}

type limiterEntry struct {
	l *limiters

	rps, conc int
	lim       *rate.Limiter
	sem       chan struct{} // replaced when conc changes; holders release the one they acquired

	// Adaptive backoff, evaluated lazily from timestamps.
	factor      float64
	lastHalved  time.Time
	recoverFrom time.Time

	queued   int // jobs enqueued that have neither reserved a token nor given up
	held     int // jobs that own a slot and a token
	lastUsed time.Time
}

func newLimiters(maxWait time.Duration) *limiters {
	return &limiters{maxWait: maxWait, now: time.Now, entries: map[uuid.UUID]*limiterEntry{}, live: 1}
}

// Enqueue registers one job for the endpoint, creating its entry or applying
// changed limits. The poll loop calls it synchronously so that the next claim's
// caps already count the job. Exactly one Acquire must follow.
func (l *limiters) Enqueue(id uuid.UUID, rps, conc int) *limiterEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	e := l.entries[id]
	if e == nil {
		e = &limiterEntry{l: l, factor: 1}
		l.entries[id] = e
	}
	if e.conc != conc {
		e.conc = conc
		e.sem = make(chan struct{}, conc)
	}
	e.rps = rps
	e.apply(now)
	e.queued++
	e.lastUsed = now
	return e
}

// SetLive sets how many workers share each endpoint's rate limit.
func (l *limiters) SetLive(n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.live = max(1, n)
	now := l.now()
	for _, e := range l.entries {
		e.apply(now)
	}
}

// Live returns the number of workers the rate limits are split across.
func (l *limiters) Live() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.live
}

// Caps reports the endpoints whose token bucket can't start max_concurrency
// more requests soon enough, with how many it can. Without the caps a
// backlogged endpoint with a low rate is claimed and released in a loop.
func (l *limiters) Caps() map[uuid.UUID]int {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	caps := map[uuid.UUID]int{}
	for id, e := range l.entries {
		e.apply(now)
		// Negative when tokens are reserved ahead.
		startable := e.lim.TokensAt(now) + float64(e.lim.Limit())*capWaitFraction*l.maxWait.Seconds()
		if c := max(0, int(math.Floor(startable))-e.queued); c < e.conc {
			caps[id] = c
		}
	}
	return caps
}

// Janitor drops entries that have been idle for a while. Their state is worth
// nothing by then: the bucket is full again and the factor has mostly recovered.
func (l *limiters) Janitor() {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	for id, e := range l.entries {
		if e.queued == 0 && e.held == 0 && now.Sub(e.lastUsed) > limiterIdle {
			delete(l.entries, id)
		}
	}
}

// apply recomputes the bucket from the limits, the live workers and the
// factor. l.mu is held.
func (e *limiterEntry) apply(now time.Time) {
	e.recover(now)
	share := float64(e.rps) / float64(e.l.live)
	limit, burst := rate.Limit(share*e.factor), max(1, int(share))
	if e.lim == nil {
		e.lim = rate.NewLimiter(limit, burst)
		return
	}
	if e.lim.Limit() != limit {
		e.lim.SetLimitAt(now, limit)
	}
	if e.lim.Burst() != burst {
		e.lim.SetBurstAt(now, burst)
	}
}

// recover applies the factor steps that are due. l.mu is held.
func (e *limiterEntry) recover(now time.Time) {
	if e.factor >= 1 {
		return
	}
	if steps := now.Sub(e.recoverFrom) / recoverEvery; steps > 0 {
		e.factor = min(1, e.factor+factorStep*float64(steps))
		e.recoverFrom = e.recoverFrom.Add(steps * recoverEvery)
	}
}

// On429 halves the endpoint's rate, at most once per second.
func (e *limiterEntry) On429() {
	e.l.mu.Lock()
	defer e.l.mu.Unlock()
	now := e.l.now()
	e.recover(now)
	e.recoverFrom = now
	if e.lastHalved.IsZero() || now.Sub(e.lastHalved) >= halveEvery {
		e.factor = max(minFactor, e.factor/2)
		e.lastHalved = now
	}
	e.apply(now)
}

// Acquire waits for a concurrency slot and a token, for at most maxWait in
// total. If the token would come too late it fails at once without using it.
// The caller must call release when the job's result is recorded.
func (e *limiterEntry) Acquire(ctx context.Context) (release func(), err error) {
	l := e.l
	l.mu.Lock()
	sem, start := e.sem, l.now()
	l.mu.Unlock()

	if err := takeSlot(ctx, sem, l.maxWait); err != nil {
		l.mu.Lock()
		e.queued--
		l.mu.Unlock()
		return nil, err
	}

	l.mu.Lock()
	now := l.now()
	e.apply(now)
	e.queued--
	e.lastUsed = now
	r := e.lim.ReserveN(now, 1)
	delay := r.DelayFrom(now)
	if delay > l.maxWait-now.Sub(start) {
		r.CancelAt(now) // same lock as the reservation, so the whole token comes back
		l.mu.Unlock()
		<-sem
		return nil, errQueueWait
	}
	e.held++
	l.mu.Unlock()

	var once sync.Once
	release = func() {
		once.Do(func() {
			l.mu.Lock()
			e.held--
			e.lastUsed = l.now()
			l.mu.Unlock()
			<-sem
		})
	}
	if delay > 0 {
		t := time.NewTimer(delay)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			l.mu.Lock()
			r.CancelAt(l.now())
			l.mu.Unlock()
			release()
			return nil, ctx.Err()
		}
	}
	return release, nil
}

func takeSlot(ctx context.Context, sem chan struct{}, maxWait time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t := time.NewTimer(maxWait)
	defer t.Stop()
	select {
	case sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return errQueueWait
	}
}
