package store

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Claimed is a delivery attempt leased to a worker.
type Claimed struct {
	AttemptID, TenantID, EventID, EndpointID uuid.UUID
	AttemptCount, MaxAttempts                int
	LeaseSeq                                 int64
}

// JobRow is what a worker needs to send a claimed attempt.
type JobRow struct {
	AttemptID            uuid.UUID
	Payload              []byte
	EventCreatedAt       time.Time
	URL                  string
	SecretEnc            []byte
	SecretKeyVersion     int
	PrevSecretEnc        []byte
	PrevSecretKeyVersion *int // nil unless a valid previous secret exists
}

// claimSQL is the M1 simple claim; M2 replaces it with SPEC §5.2's fair claim.
// $1 int batch, $2 worker id, $3 float64 lease seconds.
const claimSQL = `
WITH due AS (
    SELECT d.id
    FROM delivery_attempts d
    JOIN endpoints e ON e.id = d.endpoint_id
    WHERE d.status IN ('pending', 'retrying')
      AND d.next_attempt_at <= NOW()
      AND e.is_active
    ORDER BY d.next_attempt_at, d.id
    LIMIT $1
    FOR UPDATE OF d SKIP LOCKED
)
UPDATE delivery_attempts a
SET status = 'in_flight', locked_by = $2,
    locked_until = NOW() + make_interval(secs => $3),
    attempt_count = a.attempt_count + 1, lease_seq = a.lease_seq + 1, updated_at = NOW()
FROM due
WHERE a.id = due.id
RETURNING a.id, a.tenant_id, a.event_id, a.endpoint_id, a.attempt_count, a.max_attempts, a.lease_seq`

// Claim leases up to n due attempts to workerID for lease.
func (s *Store) Claim(ctx context.Context, workerID string, n int, lease time.Duration) ([]Claimed, error) {
	rows, err := s.Pool.Query(ctx, claimSQL, n, workerID, lease.Seconds())
	if err != nil {
		return nil, fmt.Errorf("claim: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Claimed, error) {
		var c Claimed
		err := r.Scan(&c.AttemptID, &c.TenantID, &c.EventID, &c.EndpointID, &c.AttemptCount, &c.MaxAttempts, &c.LeaseSeq)
		return c, err
	})
	if err != nil {
		return nil, fmt.Errorf("claim: %w", err)
	}
	return out, nil
}

const loadJobsSQL = `
SELECT a.id, ev.payload_raw, ev.created_at, en.url,
       en.secret_enc, en.secret_key_version,
       CASE WHEN en.prev_secret_expires_at > NOW() THEN en.prev_secret_enc END,
       CASE WHEN en.prev_secret_expires_at > NOW() THEN en.prev_secret_key_version END
FROM delivery_attempts a
JOIN events ev ON ev.id = a.event_id
JOIN endpoints en ON en.id = a.endpoint_id
WHERE a.id = ANY($1)`

// LoadJobs loads event bytes and endpoint config for claimed attempts.
func (s *Store) LoadJobs(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]JobRow, error) {
	rows, err := s.Pool.Query(ctx, loadJobsSQL, ids)
	if err != nil {
		return nil, fmt.Errorf("load jobs: %w", err)
	}
	defer rows.Close()
	out := make(map[uuid.UUID]JobRow, len(ids))
	for rows.Next() {
		var j JobRow
		if err := rows.Scan(&j.AttemptID, &j.Payload, &j.EventCreatedAt, &j.URL, &j.SecretEnc, &j.SecretKeyVersion,
			&j.PrevSecretEnc, &j.PrevSecretKeyVersion); err != nil {
			return nil, fmt.Errorf("load jobs: %w", err)
		}
		out[j.AttemptID] = j
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("load jobs: %w", err)
	}
	return out, nil
}

// Fenced updates from SPEC §5.6.
const recordSuccessSQL = `
UPDATE delivery_attempts
SET status = 'delivered', delivered_at = NOW(), last_http_status = $3, last_error = NULL,
    locked_by = NULL, locked_until = NULL, updated_at = NOW()
WHERE id = $1 AND status = 'in_flight' AND lease_seq = $2`

const recordFailureSQL = `
UPDATE delivery_attempts
SET status = $3,
    next_attempt_at = CASE WHEN $3 = 'retrying'
                           THEN NOW() + make_interval(secs => $4)
                           ELSE next_attempt_at END,
    last_http_status = $5, last_error = $6,
    locked_by = NULL, locked_until = NULL, updated_at = NOW()
WHERE id = $1 AND status = 'in_flight' AND lease_seq = $2`

// RecordSuccess marks a claimed attempt delivered and writes its log row in one
// transaction. leaseLost is true when the fenced update matched no row.
func (s *Store) RecordSuccess(ctx context.Context, c Claimed, httpStatus int, log LogEntry) (leaseLost bool, err error) {
	return s.record(ctx, c, log, func(tx pgx.Tx) (int64, error) {
		tag, err := tx.Exec(ctx, recordSuccessSQL, c.AttemptID, c.LeaseSeq, httpStatus)
		return tag.RowsAffected(), err
	})
}

// RecordFailure moves a claimed attempt to nextStatus ('retrying' or
// 'dead_letter') and writes its log row in one transaction.
func (s *Store) RecordFailure(ctx context.Context, c Claimed, nextStatus string, delay time.Duration,
	httpStatus *int, lastErr string, log LogEntry) (leaseLost bool, err error) {
	return s.record(ctx, c, log, func(tx pgx.Tx) (int64, error) {
		tag, err := tx.Exec(ctx, recordFailureSQL, c.AttemptID, c.LeaseSeq, nextStatus, delay.Seconds(), httpStatus, lastErr)
		return tag.RowsAffected(), err
	})
}

func (s *Store) record(ctx context.Context, c Claimed, log LogEntry, update func(pgx.Tx) (int64, error)) (bool, error) {
	var lost bool
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		n, err := update(tx)
		if err != nil {
			return fmt.Errorf("record attempt: %w", err)
		}
		lost = n == 0
		return insertDeliveryLog(ctx, tx, c, log, lost)
	})
	return lost, err
}
