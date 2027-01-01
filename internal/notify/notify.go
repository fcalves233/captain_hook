// Package notify coalesces "there is new work" signals into at most one
// PostgreSQL NOTIFY every 50 ms, sent from one dedicated connection (SPEC §5.1).
package notify

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/fcalves233/captain_hook/internal/store"
)

const (
	minGap      = 50 * time.Millisecond
	sendTimeout = 2 * time.Second
)

// Notifier wakes the workers. Create it with New.
type Notifier struct {
	st   *store.Store
	log  *slog.Logger
	ch   chan struct{} // capacity 1: signals coalesce
	conn *pgx.Conn     // owned by Run; nil until first use and after an error
}

// New returns a notifier; nothing is sent until Run is running.
func New(st *store.Store, log *slog.Logger) *Notifier {
	if log == nil {
		log = slog.Default()
	}
	return &Notifier{st: st, log: log, ch: make(chan struct{}, 1)}
}

// Signal asks for a notification. It never blocks.
func (n *Notifier) Signal() {
	select {
	case n.ch <- struct{}{}:
	default:
	}
}

// Run sends a notification for the signals until ctx is done, then sends a
// pending one and returns.
func (n *Notifier) Run(ctx context.Context) {
	defer n.close(ctx)
	for {
		select {
		case <-ctx.Done():
			n.flush(ctx)
			return
		case <-n.ch:
		}
		n.send(ctx)
		select { // signals that arrive now share the next notification
		case <-ctx.Done():
			n.flush(ctx)
			return
		case <-time.After(minGap):
		}
	}
}

func (n *Notifier) flush(ctx context.Context) {
	select {
	case <-n.ch:
		n.send(ctx)
	default:
	}
}

// send tries twice, the second time on a fresh connection. A dropped signal
// only costs latency: the workers' poll tick covers it.
func (n *Notifier) send(ctx context.Context) {
	// Not cancelled by ctx: the last signal must still go out on shutdown.
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sendTimeout)
	defer cancel()
	err := n.trySend(sctx)
	if err != nil {
		err = n.trySend(sctx)
	}
	if err != nil {
		n.log.Warn("notify failed, workers will find the work on their next poll", "err", err)
	}
}

func (n *Notifier) trySend(ctx context.Context) error {
	if n.conn == nil {
		conn, err := n.st.Connect(ctx)
		if err != nil {
			return err
		}
		n.conn = conn
	}
	if err := n.st.Notify(ctx, n.conn); err != nil {
		n.close(ctx)
		return err
	}
	return nil
}

func (n *Notifier) close(ctx context.Context) {
	if n.conn == nil {
		return
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sendTimeout)
	defer cancel()
	_ = n.conn.Close(cctx)
	n.conn = nil
}
