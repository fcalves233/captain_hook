// Package disp claims delivery attempts, sends them and records the results.
package disp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/fcalves233/captain_hook/internal/breaker"
	"github.com/fcalves233/captain_hook/internal/config"
	"github.com/fcalves233/captain_hook/internal/secrets"
	"github.com/fcalves233/captain_hook/internal/sign"
	"github.com/fcalves233/captain_hook/internal/store"
)

// Store is the persistence the worker needs; *store.Store satisfies it.
type Store interface {
	Claim(ctx context.Context, p store.ClaimParams) ([]store.Claimed, error)
	LoadJobs(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]store.JobRow, error)
	RecordSuccess(ctx context.Context, c store.Claimed, httpStatus int, log store.LogEntry) (store.RecordResult, error)
	RecordFailure(ctx context.Context, c store.Claimed, f store.FailureUpdate, log store.LogEntry) (store.RecordResult, error)
	Release(ctx context.Context, c store.Claimed) (leaseLost bool, err error)
	SweepExpired(ctx context.Context) (int64, error)
	SweepAutoDisabled(ctx context.Context) (int64, error)
	Heartbeat(ctx context.Context, workerID string) (live int, err error)
	Deregister(ctx context.Context, workerID string) error
	Listen(ctx context.Context, onReady, onNotify func()) error
}

// Job is a claimed attempt ready to send.
type Job struct {
	store.Claimed
	Payload        []byte
	EventCreatedAt time.Time
	URL            string
	Keys           [][]byte // current, then prev
}

const decryptErr = "internal: cannot decrypt signing secret"

// Worker claims and delivers attempts.
type Worker struct {
	cfg      config.Worker
	store    Store
	keyring  *secrets.Keyring
	client   *http.Client
	log      *slog.Logger
	id       string
	limiters *limiters
	wakeCh   chan struct{} // capacity 1
	inFlight atomic.Int64
	wg       sync.WaitGroup // attempts
	bg       sync.WaitGroup // heartbeat, sweeper, janitor, listener
	rand     randInt64N     // nil = math/rand/v2
}

// New builds a worker with a fresh id (hostname + "-" + 6 random hex chars).
func New(cfg config.Worker, st Store, kr *secrets.Keyring, client *http.Client, log *slog.Logger) *Worker {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "worker"
	}
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	id := host + "-" + hex.EncodeToString(b)
	if log == nil {
		log = slog.Default()
	}
	return &Worker{
		cfg: cfg, store: st, keyring: kr, client: client, id: id, log: log.With("worker_id", id),
		limiters: newLimiters(cfg.MaxQueueWait), wakeCh: make(chan struct{}, 1),
	}
}

// ID returns the worker id used as locked_by.
func (w *Worker) ID() string { return w.id }

// minRoundGap keeps rounds apart, so being woken is never a busy loop (SPEC §5.2).
const minRoundGap = 50 * time.Millisecond

// Run claims and delivers until ctx is cancelled, then releases what was never
// sent and drains in-flight work for up to ShutdownGrace before aborting the
// remaining requests.
func (w *Worker) Run(ctx context.Context) error {
	// hardStop is the only context.Background()-derived context: in-flight
	// requests use it so a shutdown signal lets them finish (SPEC §5.7).
	hardStop, abort := context.WithCancel(context.Background())
	defer abort()

	// Counted from the signal, so that a slow database can't push the exit past
	// the orchestrator's kill (SPEC §5.7).
	graceOver := make(chan struct{})
	context.AfterFunc(ctx, func() { time.AfterFunc(w.cfg.ShutdownGrace, func() { close(graceOver) }) })

	w.log.Info("worker started", "batch_size", w.cfg.BatchSize, "max_in_flight", w.cfg.MaxInFlight)
	w.heartbeat(ctx) // before the first claim, so the rate split is right from the start
	w.startBackground(ctx)
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()
	for {
		start := time.Now()
		w.round(ctx, hardStop)
		select {
		case <-ctx.Done():
			return w.shutdown(ctx, abort, graceOver)
		case <-time.After(max(minRoundGap, time.Since(start))):
		}
		select {
		case <-ctx.Done():
			return w.shutdown(ctx, abort, graceOver)
		case <-ticker.C:
		case <-w.wakeCh:
		}
	}
}

// wake makes the poller start a round soon. Signals coalesce.
func (w *Worker) wake() {
	select {
	case w.wakeCh <- struct{}{}:
	default:
	}
}

func (w *Worker) shutdown(ctx context.Context, abort context.CancelFunc, graceOver <-chan struct{}) error {
	w.log.Info("worker stopping", "in_flight", w.inFlight.Load())
	w.bg.Wait() // no heartbeat may re-register the worker after this
	w.deregister(ctx)
	done := make(chan struct{})
	go func() { w.wg.Wait(); close(done) }()
	select {
	case <-done:
		w.log.Info("worker stopped")
		return nil
	case <-graceOver:
	}
	w.log.Warn("shutdown grace expired, aborting in-flight requests", "in_flight", w.inFlight.Load())
	abort()
	select {
	case <-done:
		return nil
	case <-time.After(w.cfg.RecordTimeout + time.Second):
		return fmt.Errorf("worker: %d deliveries still running after shutdown", w.inFlight.Load())
	}
}

// round claims repeatedly while full batches come back.
func (w *Worker) round(ctx, hardStop context.Context) {
	for ctx.Err() == nil {
		requested, got, err := w.claimAndDispatch(ctx, hardStop)
		if err != nil {
			w.log.Error("claim failed", "err", err)
			return
		}
		if requested <= 0 || got < requested {
			return
		}
	}
}

// claimAndDispatch runs one claim and starts a goroutine per attempt. got counts
// every claimed attempt, also those that never become a job, so that a full
// batch doesn't look short.
func (w *Worker) claimAndDispatch(ctx, hardStop context.Context) (requested, got int, err error) {
	n := min(w.cfg.BatchSize, w.cfg.MaxInFlight-int(w.inFlight.Load()))
	if n <= 0 {
		return n, 0, nil // saturated; never claim work that can't start
	}
	claimed, rows, err := w.claimAndLoad(ctx, n)
	if err != nil {
		return n, len(claimed), err
	}
	for _, c := range claimed {
		log := w.attemptLog(c)
		row, ok := rows[c.AttemptID]
		if !ok {
			log.Error("claimed attempt not found by LoadJobs")
			w.releaseAsync(ctx, []store.Claimed{c})
			continue
		}
		j, err := w.buildJob(c, row)
		w.inFlight.Add(1)
		w.wg.Add(1)
		if err != nil {
			// Never sent, so it must not use up the endpoint's tokens or slots.
			log.Error("cannot decrypt signing secret", "err", err)
			go w.runUndecryptable(ctx, log, c)
			continue
		}
		// Synchronous, so the next claim's caps already count this job.
		el := w.limiters.Enqueue(j.EndpointID, row.RateLimitRPS, row.MaxConcurrency)
		go w.run(ctx, hardStop, log, j, el) // the poll loop never blocks on a slow endpoint
	}
	return n, len(claimed), nil
}

// claimAndLoad claims up to n attempts and loads what is needed to send them,
// under one RecordTimeout deadline (the first term of SPEC §5.4). A shutdown
// signal doesn't cancel it: that could strand rows that were just leased.
func (w *Worker) claimAndLoad(ctx context.Context, n int) ([]store.Claimed, map[uuid.UUID]store.JobRow, error) {
	lctx, cancel := w.recordCtx(ctx)
	defer cancel()
	claimed, err := w.store.Claim(lctx, store.ClaimParams{
		WorkerID: w.id, Batch: n, Lease: w.cfg.LeaseTTL, BreakerThreshold: w.cfg.BreakerThreshold, Caps: w.limiters.Caps(),
	})
	if err != nil || len(claimed) == 0 {
		return nil, nil, err
	}
	ids := make([]uuid.UUID, len(claimed))
	for i, c := range claimed {
		ids[i] = c.AttemptID
	}
	rows, err := w.store.LoadJobs(lctx, ids)
	if err != nil {
		w.releaseAsync(ctx, claimed)
		return claimed, nil, fmt.Errorf("load jobs: %w", err)
	}
	return claimed, rows, nil
}

func (w *Worker) attemptLog(c store.Claimed) *slog.Logger {
	return w.log.With("attempt_id", c.AttemptID, "endpoint_id", c.EndpointID, "event_id", c.EventID, "tenant_id", c.TenantID)
}

// releaseAsync hands back attempts that could not be loaded. It doesn't wake
// the poller: with the database in trouble that would be a claim/release loop.
func (w *Worker) releaseAsync(ctx context.Context, cs []store.Claimed) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		for _, c := range cs {
			w.release(ctx, w.attemptLog(c), c, "not loaded")
		}
	}()
}

// release hands an unsent attempt back to the queue, uncounted. If that fails
// too, the sweeper recovers it.
func (w *Worker) release(ctx context.Context, log *slog.Logger, c store.Claimed, reason string) {
	rctx, cancel := w.recordCtx(ctx)
	defer cancel()
	lost, err := w.store.Release(rctx, c)
	switch {
	case err != nil:
		log.Error("release failed", "reason", reason, "err", err)
	case lost:
		log.Warn("lease_lost", "status", "released")
	default:
		log.Debug("attempt released", "reason", reason)
	}
}

func (w *Worker) buildJob(c store.Claimed, row store.JobRow) (Job, error) {
	j := Job{Claimed: c, Payload: row.Payload, EventCreatedAt: row.EventCreatedAt, URL: row.URL}
	key, err := w.decryptKey(row.SecretEnc, row.SecretKeyVersion, c.EndpointID)
	if err != nil {
		return Job{}, err
	}
	j.Keys = append(j.Keys, key)
	if row.PrevSecretEnc != nil && row.PrevSecretKeyVersion != nil {
		prev, err := w.decryptKey(row.PrevSecretEnc, *row.PrevSecretKeyVersion, c.EndpointID)
		if err != nil {
			return Job{}, fmt.Errorf("previous secret: %w", err)
		}
		j.Keys = append(j.Keys, prev)
	}
	return j, nil
}

func (w *Worker) decryptKey(ct []byte, version int, endpointID uuid.UUID) ([]byte, error) {
	pt, err := w.keyring.Decrypt(ct, version, endpointID[:])
	if err != nil {
		return nil, err
	}
	return sign.ParseSecret(string(pt))
}

// runUndecryptable records the failure of an attempt whose signing secret can't
// be decrypted.
func (w *Worker) runUndecryptable(ctx context.Context, log *slog.Logger, c store.Claimed) {
	defer w.wake()
	defer w.wg.Done()
	defer w.inFlight.Add(-1)
	status := StatusRetrying
	if c.AttemptCount >= c.MaxAttempts {
		status = StatusDeadLetter
	}
	entry := store.LogEntry{AttemptNumber: c.AttemptCount, RequestHeaders: map[string]string{}, ErrorMessage: ptr(decryptErr)}
	// Breaker nil: this failure isn't the endpoint's fault.
	w.recordFailure(ctx, log, c, store.FailureUpdate{
		NextStatus: status, Delay: nextDelay(c.AttemptCount, 0, w.rand), LastError: decryptErr,
	}, entry)
}

// run waits for the endpoint's limits, sends the attempt and records the
// result. The concurrency slot is held until the record is written, so the
// local count matches the database's.
func (w *Worker) run(ctx, hardStop context.Context, log *slog.Logger, j Job, el *limiterEntry) {
	defer w.wake() // a slot is free: the poller may be able to claim again (SPEC §5.2)
	defer w.wg.Done()
	defer w.inFlight.Add(-1)

	release, err := el.Acquire(ctx)
	if err != nil {
		w.release(ctx, log, j.Claimed, err.Error())
		return
	}
	defer release()
	if ctx.Err() != nil { // shutting down: don't start a new request
		w.release(ctx, log, j.Claimed, "shutting down")
		return
	}
	w.send(ctx, hardStop, log, j, el)
}

func (w *Worker) send(ctx, hardStop context.Context, log *slog.Logger, j Job, el *limiterEntry) {
	c := j.Claimed
	reqCtx, cancel := context.WithTimeout(hardStop, w.cfg.RequestTimeout)
	res, headers := deliver(reqCtx, w.client, j, time.Now())
	cancel()
	if res.Status == http.StatusTooManyRequests {
		el.On429()
	}

	entry := store.LogEntry{
		AttemptNumber:  c.AttemptCount,
		RequestHeaders: headers,
		DurationMS:     int(res.Duration.Milliseconds()),
	}
	var httpStatus *int
	if res.Status != 0 {
		httpStatus = ptr(res.Status)
		entry.ResponseStatus = httpStatus
		entry.BodySnippet = ptr(res.Snippet)
	}
	if res.Err != nil {
		entry.ErrorMessage = ptr(errorText(res.Err))
	}

	status, lastErr := classify(res, c.AttemptCount, c.MaxAttempts)
	if status == StatusDelivered {
		rctx, rcancel := w.recordCtx(ctx)
		defer rcancel()
		rec, err := w.store.RecordSuccess(rctx, c, res.Status, entry)
		w.logRecord(log, status, res.Status, rec, err)
		return
	}
	f := store.FailureUpdate{NextStatus: status, HTTPStatus: httpStatus, LastError: lastErr}
	if status == StatusRetrying {
		f.Delay = nextDelay(c.AttemptCount, ParseRetryAfter(res.RetryAfterRaw, time.Now()), w.rand)
	}
	aborted := res.Status == 0 && hardStop.Err() != nil // by us, at the end of the shutdown grace
	if breaker.CountsAsFailure(res.Status) && !aborted {
		f.Breaker = &breaker.Policy{Threshold: w.cfg.BreakerThreshold, AutoDisableAfter: w.cfg.AutoDisableAfter}
	}
	w.recordFailure(ctx, log, c, f, entry)
}

func (w *Worker) recordCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	// A shutdown signal must not abort the write; a stuck database must not hang the worker.
	return context.WithTimeout(context.WithoutCancel(ctx), w.cfg.RecordTimeout)
}

func (w *Worker) recordFailure(ctx context.Context, log *slog.Logger, c store.Claimed, f store.FailureUpdate, entry store.LogEntry) {
	rctx, cancel := w.recordCtx(ctx)
	defer cancel()
	rec, err := w.store.RecordFailure(rctx, c, f, entry)
	code := 0
	if f.HTTPStatus != nil {
		code = *f.HTTPStatus
	}
	w.logRecord(log.With("last_error", f.LastError, "delay_s", f.Delay.Seconds()), f.NextStatus, code, rec, err)
}

func (w *Worker) logRecord(log *slog.Logger, status string, httpStatus int, rec store.RecordResult, err error) {
	switch {
	case err != nil:
		log.Error("record result failed", "status", status, "http_status", httpStatus, "err", err)
	case rec.LeaseLost:
		log.Warn("lease_lost", "status", status, "http_status", httpStatus)
	default:
		log.Info("attempt recorded", "status", status, "http_status", httpStatus)
	}
	if rec.BreakerOpened {
		log.Warn("breaker opened")
	}
	if rec.AutoDisabled {
		log.Error("endpoint auto-disabled", "dead_lettered", rec.DeadLettered)
	}
}

func ptr[T any](v T) *T { return &v }
