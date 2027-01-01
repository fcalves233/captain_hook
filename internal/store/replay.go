package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ErrNotDeadLetter is returned when replaying an attempt that isn't in the DLQ.
var ErrNotDeadLetter = errors.New("store: attempt is not a dead letter")

// ErrEndpointDisabled is returned when replaying on an auto-disabled endpoint:
// the sweeper would dead-letter the attempts again. Enable the endpoint instead.
var ErrEndpointDisabled = errors.New("store: endpoint is auto-disabled")

// replayableSQL takes no lock on purpose. Recording a failure needs the endpoint
// row and waits for it with a pool connection in hand, so a lock held for a
// whole batch would stall the worker for every tenant (SPEC §5.9).
const replayableSQL = `
SELECT auto_disabled_at IS NOT NULL FROM endpoints
WHERE id = $1 AND tenant_id = $2 AND deleted_at IS NULL`

// checkReplayable checks that the endpoint may be replayed. If it is
// auto-disabled right after this, the sweeper dead-letters the attempts again.
func checkReplayable(ctx context.Context, db DBTX, tenantID, endpointID uuid.UUID) error {
	var autoDisabled bool
	err := db.QueryRow(ctx, replayableSQL, endpointID, tenantID).Scan(&autoDisabled)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return ErrNotFound
	case err != nil:
		return fmt.Errorf("get endpoint: %w", err)
	case autoDisabled:
		return ErrEndpointDisabled
	}
	return nil
}

const attemptEndpointSQL = `SELECT endpoint_id FROM delivery_attempts WHERE id = $1 AND tenant_id = $2`

const replayAttemptSQL = `
UPDATE delivery_attempts
SET status = 'pending', attempt_count = 0, next_attempt_at = NOW(),
    last_error = NULL, last_http_status = NULL, locked_by = NULL, locked_until = NULL,
    updated_at = NOW()
WHERE id = $1 AND status = 'dead_letter'`

// ReplayAttempt moves one dead letter back to pending. It returns ErrNotFound,
// ErrEndpointDisabled or ErrNotDeadLetter, checked in that order.
//
// It must never lock the attempt with SELECT … FOR UPDATE: that would wait for a
// result that is being recorded.
func (s *Store) ReplayAttempt(ctx context.Context, tenantID, attemptID uuid.UUID) error {
	var endpointID uuid.UUID
	err := s.Pool.QueryRow(ctx, attemptEndpointSQL, attemptID, tenantID).Scan(&endpointID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("get attempt: %w", err)
	}
	if err := checkReplayable(ctx, s.Pool, tenantID, endpointID); err != nil {
		return err
	}
	tag, err := s.Pool.Exec(ctx, replayAttemptSQL, attemptID)
	if err != nil {
		return fmt.Errorf("replay attempt: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotDeadLetter
	}
	return nil
}

const replayCutoffSQL = `SELECT NOW()`

// replayEndpointSQL replays one batch. $3 = optional lower bound, $4 = when
// this replay started, $5 = batch size.
const replayEndpointSQL = `
UPDATE delivery_attempts
SET status = 'pending', attempt_count = 0, next_attempt_at = NOW(),
    last_error = NULL, last_http_status = NULL, locked_by = NULL, locked_until = NULL,
    updated_at = NOW()
WHERE id = ANY (ARRAY(
    SELECT id FROM delivery_attempts
    WHERE tenant_id = $1 AND endpoint_id = $2 AND status = 'dead_letter'
      AND ($3::timestamptz IS NULL OR created_at >= $3::timestamptz)
      AND updated_at < $4::timestamptz
    LIMIT $5
    FOR UPDATE SKIP LOCKED))`

// ReplayEndpoint moves an endpoint's dead letters (created at or after since,
// if set) back to pending and returns how many. Each batch is its own
// transaction. On an error the finished batches stay replayed and n counts
// them; repeating the call is safe.
func (s *Store) ReplayEndpoint(ctx context.Context, tenantID, endpointID uuid.UUID, since *time.Time) (n int64, err error) {
	// Attempts that fail again while this runs are newer than the cutoff, so
	// the loop ends.
	var cutoff time.Time
	if err := s.Pool.QueryRow(ctx, replayCutoffSQL).Scan(&cutoff); err != nil {
		return 0, fmt.Errorf("replay cutoff: %w", err)
	}
	for {
		var batch int64
		err := s.InTx(ctx, func(tx pgx.Tx) (err error) {
			batch, err = replayBatch(ctx, tx, tenantID, endpointID, since, cutoff)
			return err
		})
		if err != nil {
			return n, err
		}
		n += batch
		if batch < deadLetterBatch {
			return n, nil
		}
	}
}

// bulkReplayLockSQL makes the bulk replays of an endpoint take turns; nothing
// else takes this lock. Otherwise a repeated replay would skip the rows that an
// unfinished batch holds and report that nothing is left, although that batch
// may still roll back.
const bulkReplayLockSQL = `SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text, 0))`

// replayBatch replays one batch; fewer than deadLetterBatch rows means that
// nothing is left. The lock has its own statement, so that the update sees what
// the previous holder committed.
func replayBatch(ctx context.Context, tx pgx.Tx, tenantID, endpointID uuid.UUID, since *time.Time, cutoff time.Time) (int64, error) {
	if _, err := tx.Exec(ctx, bulkReplayLockSQL, endpointID); err != nil {
		return 0, fmt.Errorf("lock replay: %w", err)
	}
	if err := checkReplayable(ctx, tx, tenantID, endpointID); err != nil {
		return 0, err
	}
	tag, err := tx.Exec(ctx, replayEndpointSQL, tenantID, endpointID, since, cutoff, deadLetterBatch)
	if err != nil {
		return 0, fmt.Errorf("replay endpoint: %w", err)
	}
	return tag.RowsAffected(), nil
}

const enableEndpointSQL = `
UPDATE endpoints
SET is_active = TRUE, auto_disabled_at = NULL, disabled_reason = NULL,
    consecutive_failures = 0, failing_since = NULL, disabled_until = NULL, breaker_trips = 0,
    updated_at = NOW()
WHERE id = $1 AND tenant_id = $2 AND deleted_at IS NULL`

// EnableEndpoint activates an endpoint and clears its auto-disable and breaker
// state. It is idempotent.
func (s *Store) EnableEndpoint(ctx context.Context, tenantID, endpointID uuid.UUID) error {
	tag, err := s.Pool.Exec(ctx, enableEndpointSQL, endpointID, tenantID)
	if err != nil {
		return fmt.Errorf("enable endpoint: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
