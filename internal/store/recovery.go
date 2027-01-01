package store

import (
	"context"
	"fmt"
)

// SweepBatch and SweepAutoDisabledBatch are the most rows one sweep statement
// changes; a sweep that returns fewer has nothing left to do (SPEC §5.8).
const (
	SweepBatch             = 1000
	SweepAutoDisabledBatch = deadLetterBatch
)

// releaseSQL hands an unsent attempt back (SPEC §5.7). lease_seq stays as is.
const releaseSQL = `
UPDATE delivery_attempts
SET status = CASE WHEN attempt_count - 1 = 0 THEN 'pending' ELSE 'retrying' END,
    attempt_count = attempt_count - 1,
    next_attempt_at = NOW(), locked_by = NULL, locked_until = NULL, updated_at = NOW()
WHERE id = $1 AND status = 'in_flight' AND lease_seq = $2`

// Release returns a claimed attempt that was never sent to the queue, without
// counting the attempt. leaseLost is true when the lease was no longer ours.
func (s *Store) Release(ctx context.Context, c Claimed) (leaseLost bool, err error) {
	tag, err := s.Pool.Exec(ctx, releaseSQL, c.AttemptID, c.LeaseSeq)
	if err != nil {
		return false, fmt.Errorf("release attempt: %w", err)
	}
	return tag.RowsAffected() == 0, nil
}

const sweepExpiredSQL = `
UPDATE delivery_attempts
SET status = CASE WHEN attempt_count >= max_attempts THEN 'dead_letter' ELSE 'retrying' END,
    next_attempt_at = NOW(),
    last_error = 'lease expired (worker crashed or stalled)',
    locked_by = NULL, locked_until = NULL, updated_at = NOW()
WHERE id IN (
    SELECT id FROM delivery_attempts
    WHERE status = 'in_flight' AND locked_until < NOW()
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)`

// SweepExpired recovers one batch of attempts whose lease expired.
func (s *Store) SweepExpired(ctx context.Context) (int64, error) {
	tag, err := s.Pool.Exec(ctx, sweepExpiredSQL, SweepBatch)
	if err != nil {
		return 0, fmt.Errorf("sweep expired leases: %w", err)
	}
	return tag.RowsAffected(), nil
}

// sweepAutoDisabledSQL share-locks the endpoints, so an enable waits for the
// sweep and the replay after it sees everything that was dead-lettered
// (SPEC §5.8). It never waits itself, so it can't deadlock.
const sweepAutoDisabledSQL = `
WITH disabled AS (
    SELECT e.id FROM endpoints e
    WHERE e.auto_disabled_at IS NOT NULL
      AND EXISTS (SELECT 1 FROM delivery_attempts q
                  WHERE q.endpoint_id = e.id AND q.status IN ('pending', 'retrying'))
    FOR SHARE OF e SKIP LOCKED
)
UPDATE delivery_attempts
SET status = 'dead_letter', last_error = 'endpoint auto-disabled', updated_at = NOW()
WHERE id = ANY (ARRAY(
    SELECT a.id
    FROM disabled e
    JOIN delivery_attempts a ON a.endpoint_id = e.id
    WHERE a.status IN ('pending', 'retrying')
    LIMIT $1
    FOR UPDATE OF a SKIP LOCKED))`

// SweepAutoDisabled dead-letters one batch of what is still queued for
// auto-disabled endpoints.
func (s *Store) SweepAutoDisabled(ctx context.Context) (int64, error) {
	tag, err := s.Pool.Exec(ctx, sweepAutoDisabledSQL, SweepAutoDisabledBatch)
	if err != nil {
		return 0, fmt.Errorf("sweep auto-disabled endpoints: %w", err)
	}
	return tag.RowsAffected(), nil
}
