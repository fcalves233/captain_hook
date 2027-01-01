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

// lockEndpointSQL serialises replays of an endpoint. NO KEY UPDATE, because
// plain FOR UPDATE would block ingest: fan-out's foreign-key check takes
// FOR KEY SHARE on the endpoint (SPEC §5.9).
const lockEndpointSQL = `
SELECT auto_disabled_at IS NOT NULL FROM endpoints
WHERE id = $1 AND tenant_id = $2 AND deleted_at IS NULL
FOR NO KEY UPDATE`

// lockForReplay locks the endpoint and checks that it may be replayed.
func lockForReplay(ctx context.Context, tx pgx.Tx, tenantID, endpointID uuid.UUID) error {
	var autoDisabled bool
	err := tx.QueryRow(ctx, lockEndpointSQL, endpointID, tenantID).Scan(&autoDisabled)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return ErrNotFound
	case err != nil:
		return fmt.Errorf("lock endpoint: %w", err)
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
// It must never lock the attempt with SELECT … FOR UPDATE: recording a result
// locks the attempt and then the endpoint, so the two would deadlock.
func (s *Store) ReplayAttempt(ctx context.Context, tenantID, attemptID uuid.UUID) error {
	return s.InTx(ctx, func(tx pgx.Tx) error {
		var endpointID uuid.UUID
		err := tx.QueryRow(ctx, attemptEndpointSQL, attemptID, tenantID).Scan(&endpointID)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("get attempt: %w", err)
		}
		if err := lockForReplay(ctx, tx, tenantID, endpointID); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, replayAttemptSQL, attemptID)
		if err != nil {
			return fmt.Errorf("replay attempt: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrNotDeadLetter
		}
		return nil
	})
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
		err := s.InTx(ctx, func(tx pgx.Tx) error {
			if err := lockForReplay(ctx, tx, tenantID, endpointID); err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, replayEndpointSQL, tenantID, endpointID, since, cutoff, deadLetterBatch)
			if err != nil {
				return fmt.Errorf("replay endpoint: %w", err)
			}
			batch = tag.RowsAffected()
			return nil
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
