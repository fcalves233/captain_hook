package disp

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fcalves233/captain_hook/internal/store"
)

// fakeStore fakes what the background jobs call; anything else panics.
type fakeStore struct {
	Store
	claim  func(context.Context) ([]store.Claimed, error)
	sweeps []int64 // what SweepExpired returns, in order
	swept  int
	listen func(ctx context.Context, onReady func()) error
}

func (f *fakeStore) Claim(ctx context.Context, _ store.ClaimParams) ([]store.Claimed, error) {
	return f.claim(ctx)
}

func (f *fakeStore) SweepExpired(context.Context) (int64, error) {
	f.swept++
	return f.sweeps[f.swept-1], nil
}

func (f *fakeStore) SweepAutoDisabled(context.Context) (int64, error) { return 0, nil }
func (f *fakeStore) Heartbeat(context.Context, string) (int, error)   { return 1, nil }

// Deregister hangs until its deadline.
func (f *fakeStore) Deregister(ctx context.Context, _ string) error {
	<-ctx.Done()
	return ctx.Err()
}

func (f *fakeStore) Listen(ctx context.Context, onReady, _ func()) error {
	return f.listen(ctx, onReady)
}

func fakeWorker(f *fakeStore) *Worker {
	return New(testConfig(), f, nil, nil, slog.New(slog.NewJSONHandler(io.Discard, nil)))
}

// A sweep goes on while batches come back full, up to its limit.
func TestSweepRepeatsFullBatches(t *testing.T) {
	f := &fakeStore{sweeps: []int64{store.SweepBatch, store.SweepBatch, 7, 0}}
	fakeWorker(f).sweep(t.Context())
	if f.swept != 3 {
		t.Fatalf("%d batches, want 3", f.swept)
	}
	f = &fakeStore{sweeps: slices.Repeat([]int64{store.SweepBatch}, 2*maxSweepBatches)}
	fakeWorker(f).sweep(t.Context())
	if f.swept != maxSweepBatches {
		t.Fatalf("%d batches, want %d", f.swept, maxSweepBatches)
	}
}

// The reconnect delay doubles up to its limit, and a subscription that worked
// resets it.
func TestListenBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var gaps []time.Duration
		calls, last := 0, time.Now()
		f := &fakeStore{listen: func(_ context.Context, onReady func()) error {
			if calls++; calls > 1 {
				gaps = append(gaps, time.Since(last))
			}
			last = time.Now()
			switch calls {
			case 8:
				onReady()
			case 10:
				cancel()
			}
			return errors.New("injected failure")
		}}
		fakeWorker(f).listen(ctx)
		want := []time.Duration{1, 2, 4, 8, 16, 30, 30, 1, 2}
		for i := range want {
			want[i] *= time.Second
		}
		if !slices.Equal(gaps, want) {
			t.Fatalf("delays %v, want %v", gaps, want)
		}
	})
}

// The grace period counts from the signal: a hanging database delays the exit
// by no more than the time reserved for recording.
func TestShutdownDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		claiming := make(chan struct{}, 1)
		f := &fakeStore{
			claim: func(ctx context.Context) ([]store.Claimed, error) {
				claiming <- struct{}{}
				<-ctx.Done()
				return nil, ctx.Err()
			},
			listen: func(ctx context.Context, _ func()) error {
				<-ctx.Done()
				return ctx.Err()
			},
		}
		w := fakeWorker(f)
		w.wg.Add(1) // a delivery that never ends
		defer w.wg.Done()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx) }()
		<-claiming
		cancel()
		start := time.Now()
		if err := <-done; err == nil {
			t.Error("Run hid the unfinished delivery")
		}
		if took, want := time.Since(start), w.cfg.ShutdownGrace+w.cfg.RecordTimeout+time.Second; took != want {
			t.Errorf("Run took %v after the signal, want %v", took, want)
		}
	})
}

// A request aborted at the end of the grace period is recorded for a retry, and
// doesn't count against the endpoint.
func TestShutdownGraceExpires(t *testing.T) {
	e := newEnv(t)
	started, gate := make(chan struct{}, 1), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		started <- struct{}{}
		<-gate
	}))
	defer srv.Close()
	defer close(gate)
	e.endpoint(srv.URL)
	id, _ := e.event()
	cfg := testConfig()
	cfg.ShutdownGrace = 200 * time.Millisecond
	_, cancel, done := e.startWorker(cfg)
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("request never started")
	}
	cancel()
	e.waitStopped(done, 5*time.Second)
	if a := e.attempt(id); a.Status != "retrying" || a.AttemptCount != 1 || a.LastError == nil {
		t.Fatalf("attempt %+v", a)
	}
	if n := e.int("SELECT count(*) FROM endpoints WHERE consecutive_failures = 0 AND failing_since IS NULL"); n != 1 {
		t.Fatal("the worker's own abort counted against the endpoint")
	}
}
