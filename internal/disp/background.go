package disp

import (
	"context"
	"time"

	"github.com/fcalves233/captain_hook/internal/store"
)

const (
	janitorInterval   = time.Minute
	deregisterTimeout = 2 * time.Second
	maxSweepBatches   = 20 // per statement and sweep
)

// startBackground starts the periodic jobs. They stop with ctx; w.bg tracks
// them. Their errors are logged and never stop the worker.
func (w *Worker) startBackground(ctx context.Context) {
	w.every(ctx, w.cfg.HeartbeatInterval, w.heartbeat)
	w.every(ctx, w.cfg.SweepInterval, w.sweep)
	w.every(ctx, janitorInterval, func(context.Context) { w.limiters.Janitor() })
}

func (w *Worker) every(ctx context.Context, interval time.Duration, fn func(context.Context)) {
	w.bg.Add(1)
	go func() {
		defer w.bg.Done()
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				fn(ctx)
			}
		}
	}()
}

// heartbeat refreshes the registry row and re-balances the rate split when the
// number of live workers changed (SPEC §5.10).
func (w *Worker) heartbeat(ctx context.Context) {
	hctx, cancel := context.WithTimeout(ctx, w.cfg.RecordTimeout)
	defer cancel()
	live, err := w.store.Heartbeat(hctx, w.id)
	if err != nil {
		if ctx.Err() == nil {
			w.log.Error("heartbeat failed", "err", err)
		}
		return // keep the last known split
	}
	if before := w.limiters.Live(); live != before {
		w.limiters.SetLive(live)
		w.log.Info("live workers changed", "live", live, "before", before)
	}
}

// deregister removes the registry row on shutdown, so the other workers take
// over this one's share of the rate limits at their next heartbeat.
func (w *Worker) deregister(ctx context.Context) {
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), deregisterTimeout)
	defer cancel()
	if err := w.store.Deregister(dctx, w.id); err != nil {
		w.log.Error("deregister failed", "err", err)
	}
}

// sweep recovers expired leases and drains the queues of auto-disabled
// endpoints (SPEC §5.8).
func (w *Worker) sweep(ctx context.Context) {
	if n := w.sweepAll(ctx, "expired leases", w.store.SweepExpired, store.SweepBatch); n > 0 {
		w.log.Warn("swept expired leases", "count", n)
		w.wake()
	}
	if n := w.sweepAll(ctx, "auto-disabled endpoints", w.store.SweepAutoDisabled, store.SweepAutoDisabledBatch); n > 0 {
		w.log.Warn("dead-lettered the queue of auto-disabled endpoints", "count", n)
		w.wake()
	}
}

// sweepAll repeats fn while it returns full batches and returns the total.
func (w *Worker) sweepAll(ctx context.Context, what string, fn func(context.Context) (int64, error), batch int64) (total int64) {
	for range maxSweepBatches {
		bctx, cancel := context.WithTimeout(ctx, w.cfg.RecordTimeout)
		n, err := fn(bctx)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				w.log.Error("sweep failed", "what", what, "err", err)
			}
			return total
		}
		total += n
		if n < batch {
			return total
		}
	}
	return total
}
