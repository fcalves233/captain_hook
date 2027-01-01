package notify

import (
	"context"
	"io"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fcalves233/captain_hook/internal/store"
	"github.com/fcalves233/captain_hook/internal/store/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

type fixture struct {
	t        *testing.T
	st       *store.Store
	n        *Notifier
	received atomic.Int64
	stop     func() // stops the notifier and waits for it
}

// setup starts a listener and a running notifier.
func setup(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{t: t, st: &store.Store{Pool: pgtest.Pool(t)}}
	f.n = New(f.st, slog.New(slog.NewJSONHandler(io.Discard, nil)))

	ready, listenDone := make(chan struct{}), make(chan struct{})
	lctx, stopListen := context.WithCancel(context.Background())
	go func() {
		defer close(listenDone)
		_ = f.st.Listen(lctx, func() { close(ready) }, func() { f.received.Add(1) })
	}()
	t.Cleanup(func() { stopListen(); <-listenDone })
	select {
	case <-ready:
	case <-time.After(10 * time.Second):
		t.Fatal("listener never ready")
	}

	nctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() { defer close(runDone); f.n.Run(nctx) }()
	f.stop = func() { cancel(); <-runDone }
	t.Cleanup(f.stop)
	return f
}

func (f *fixture) waitReceived(atLeast int64) {
	f.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for f.received.Load() < atLeast {
		if time.Now().After(deadline) {
			f.t.Fatalf("%d notifications, want at least %d", f.received.Load(), atLeast)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestSignalsCoalesce(t *testing.T) {
	f := setup(t)
	f.n.Signal() // opens the connection
	f.waitReceived(1)

	for range 100 {
		f.n.Signal()
	}
	loopEnd := time.Now()
	f.waitReceived(2)
	time.Sleep(time.Until(loopEnd.Add(100 * time.Millisecond))) // the window the limit is stated for
	if n := f.received.Load(); n > 3 {
		t.Fatalf("%d notifications for 101 signals, want at most 3", n)
	}
}

func TestReconnects(t *testing.T) {
	f := setup(t)
	f.n.Signal()
	f.waitReceived(1)
	var killed int
	if err := f.st.Pool.QueryRow(t.Context(), `
		SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
		WHERE datname = current_database() AND pid <> pg_backend_pid() AND query LIKE 'SELECT pg_notify(%'`).Scan(&killed); err != nil || killed != 1 {
		t.Fatalf("terminated %d backends, %v", killed, err)
	}
	f.n.Signal()
	f.waitReceived(2)
}

func TestPendingSignalSentOnStop(t *testing.T) {
	f := setup(t)
	f.n.Signal()
	f.waitReceived(1)
	f.n.Signal()
	f.stop()
	f.waitReceived(2)
}
