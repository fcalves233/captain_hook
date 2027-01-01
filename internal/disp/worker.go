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

	"github.com/fcalves233/captain_hook/internal/config"
	"github.com/fcalves233/captain_hook/internal/secrets"
	"github.com/fcalves233/captain_hook/internal/sign"
	"github.com/fcalves233/captain_hook/internal/store"
)

// Store is the persistence the worker needs; *store.Store satisfies it.
type Store interface {
	Claim(ctx context.Context, p store.ClaimParams) ([]store.Claimed, error)
	LoadJobs(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]store.JobRow, error)
	RecordSuccess(ctx context.Context, c store.Claimed, httpStatus int, log store.LogEntry) (leaseLost bool, err error)
	RecordFailure(ctx context.Context, c store.Claimed, nextStatus string, delay time.Duration,
		httpStatus *int, lastErr string, log store.LogEntry) (leaseLost bool, err error)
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
	inFlight atomic.Int64
	wg       sync.WaitGroup
	rand     randInt64N // nil = math/rand/v2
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
	return &Worker{cfg: cfg, store: st, keyring: kr, client: client, id: id, log: log.With("worker_id", id)}
}

// ID returns the worker id used as locked_by.
func (w *Worker) ID() string { return w.id }

// Run claims and delivers until ctx is cancelled, then drains in-flight work
// for up to ShutdownGrace before aborting the remaining requests.
func (w *Worker) Run(ctx context.Context) error {
	// hardStop is the only context.Background()-derived context: in-flight
	// requests use it so a shutdown signal lets them finish (SPEC §5.7).
	hardStop, abort := context.WithCancel(context.Background())
	defer abort()

	w.log.Info("worker started", "batch_size", w.cfg.BatchSize, "max_in_flight", w.cfg.MaxInFlight)
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()
	for {
		w.round(ctx, hardStop)
		select {
		case <-ctx.Done():
			return w.shutdown(abort)
		case <-ticker.C:
		}
	}
}

func (w *Worker) shutdown(abort context.CancelFunc) error {
	w.log.Info("worker stopping", "in_flight", w.inFlight.Load())
	done := make(chan struct{})
	go func() { w.wg.Wait(); close(done) }()
	select {
	case <-done:
		w.log.Info("worker stopped")
		return nil
	case <-time.After(w.cfg.ShutdownGrace):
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
			if ctx.Err() == nil {
				w.log.Error("claim failed", "err", err)
			}
			return
		}
		if requested <= 0 || got < requested {
			return
		}
	}
}

func (w *Worker) claimAndDispatch(ctx, hardStop context.Context) (requested, got int, err error) {
	n := min(w.cfg.BatchSize, w.cfg.MaxInFlight-int(w.inFlight.Load()))
	if n <= 0 {
		return n, 0, nil // saturated; never claim work that can't start
	}
	claimed, err := w.store.Claim(ctx, store.ClaimParams{
		WorkerID: w.id, Batch: n, Lease: w.cfg.LeaseTTL, BreakerThreshold: w.cfg.BreakerThreshold,
	})
	if err != nil {
		return n, 0, err
	}
	if len(claimed) == 0 {
		return n, 0, nil
	}
	ids := make([]uuid.UUID, len(claimed))
	for i, c := range claimed {
		ids[i] = c.AttemptID
	}
	// The rows are leased now: load them even if ctx was just cancelled, so
	// they are delivered rather than stranded until the M2 sweeper.
	lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.RecordTimeout)
	rows, err := w.store.LoadJobs(lctx, ids)
	cancel()
	if err != nil {
		return n, len(claimed), fmt.Errorf("load jobs: %w", err)
	}
	for _, c := range claimed {
		row, ok := rows[c.AttemptID]
		if !ok {
			w.log.Error("claimed attempt not found by LoadJobs", "attempt_id", c.AttemptID, "endpoint_id", c.EndpointID)
			continue
		}
		w.inFlight.Add(1)
		w.wg.Add(1)
		go w.process(ctx, hardStop, c, row) // the poll loop never blocks on a slow endpoint
	}
	return n, len(claimed), nil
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

func (w *Worker) process(ctx, hardStop context.Context, c store.Claimed, row store.JobRow) {
	defer w.wg.Done()
	defer w.inFlight.Add(-1)
	log := w.log.With("attempt_id", c.AttemptID, "endpoint_id", c.EndpointID, "event_id", c.EventID, "tenant_id", c.TenantID)

	j, err := w.buildJob(c, row)
	if err != nil {
		log.Error("cannot decrypt signing secret", "err", err)
		status := StatusRetrying
		if c.AttemptCount >= c.MaxAttempts {
			status = StatusDeadLetter
		}
		entry := store.LogEntry{AttemptNumber: c.AttemptCount, RequestHeaders: map[string]string{}, ErrorMessage: ptr(decryptErr)}
		w.recordFailure(ctx, log, c, status, nextDelay(c.AttemptCount, 0, w.rand), nil, decryptErr, entry)
		return
	}

	reqCtx, cancel := context.WithTimeout(hardStop, w.cfg.RequestTimeout)
	res, headers := deliver(reqCtx, w.client, j, time.Now())
	cancel()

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
		lost, err := w.store.RecordSuccess(rctx, c, res.Status, entry)
		w.logRecord(log, status, res.Status, lost, err)
		return
	}
	var delay time.Duration
	if status == StatusRetrying {
		delay = nextDelay(c.AttemptCount, ParseRetryAfter(res.RetryAfterRaw, time.Now()), w.rand)
	}
	w.recordFailure(ctx, log, c, status, delay, httpStatus, lastErr, entry)
}

func (w *Worker) recordCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	// A shutdown signal must not abort the write; a stuck database must not hang the worker.
	return context.WithTimeout(context.WithoutCancel(ctx), w.cfg.RecordTimeout)
}

func (w *Worker) recordFailure(ctx context.Context, log *slog.Logger, c store.Claimed, status string, delay time.Duration,
	httpStatus *int, lastErr string, entry store.LogEntry) {
	rctx, cancel := w.recordCtx(ctx)
	defer cancel()
	lost, err := w.store.RecordFailure(rctx, c, status, delay, httpStatus, lastErr, entry)
	code := 0
	if httpStatus != nil {
		code = *httpStatus
	}
	w.logRecord(log.With("last_error", lastErr, "delay_s", delay.Seconds()), status, code, lost, err)
}

func (w *Worker) logRecord(log *slog.Logger, status string, httpStatus int, lost bool, err error) {
	switch {
	case err != nil:
		log.Error("record result failed", "status", status, "http_status", httpStatus, "err", err)
	case lost:
		log.Warn("lease_lost", "status", status, "http_status", httpStatus)
	default:
		log.Info("attempt recorded", "status", status, "http_status", httpStatus)
	}
}

func ptr[T any](v T) *T { return &v }
