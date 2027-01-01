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

// ClaimParams configures one fair claim (SPEC §5.2).
type ClaimParams struct {
	WorkerID         string
	Batch            int
	Lease            time.Duration
	BreakerThreshold int
	Caps             map[uuid.UUID]int // claim caps (SPEC §5.3); nil = none
}

// claimSQL is SPEC §5.2's fair claim: endpoints first (round-robin by tenant),
// rows second. The note under the query in the spec lists three details that
// look redundant but matter for performance (the due-row count and ORDER BY in
// "wanted", and the ANY(ARRAY(...)) in the UPDATE).
//
// $1 int batch, $2 worker id, $3 float64 lease seconds, $4 int breaker
// threshold, $5 uuid[] and $6 int[] claim caps.
const claimSQL = `
WITH RECURSIVE queued AS (
    (SELECT endpoint_id, next_attempt_at FROM delivery_attempts
     WHERE status IN ('pending', 'retrying')
     ORDER BY endpoint_id, next_attempt_at LIMIT 1)
    UNION ALL
    SELECT n.endpoint_id, n.next_attempt_at
    FROM queued q
    CROSS JOIN LATERAL (
        SELECT endpoint_id, next_attempt_at FROM delivery_attempts
        WHERE status IN ('pending', 'retrying') AND endpoint_id > q.endpoint_id
        ORDER BY endpoint_id, next_attempt_at LIMIT 1) n
),
ready AS (
    SELECT e.id AS endpoint_id, e.tenant_id, q.next_attempt_at AS oldest_due,
           LEAST(CASE WHEN e.consecutive_failures >= $4::int THEN 1 ELSE e.max_concurrency END
                 - (SELECT count(*) FROM delivery_attempts f
                    WHERE f.endpoint_id = e.id AND f.status = 'in_flight'), c.cap) AS free
    FROM queued q
    JOIN endpoints e ON e.id = q.endpoint_id
    LEFT JOIN unnest($5::uuid[], $6::int[]) AS c(endpoint_id, cap) ON c.endpoint_id = e.id
    WHERE q.next_attempt_at <= NOW() AND e.is_active
      AND (e.disabled_until IS NULL OR e.disabled_until <= NOW())
),
ranked AS (
    SELECT r.*, ROW_NUMBER() OVER (PARTITION BY tenant_id ORDER BY oldest_due, endpoint_id) AS tenant_rank
    FROM ready r WHERE free > 0
    ORDER BY tenant_rank, oldest_due, endpoint_id
    LIMIT $1::int
),
wanted AS (
    SELECT r.endpoint_id, r.tenant_rank, r.oldest_due, d.n
    FROM ranked r
    CROSS JOIN LATERAL (
        SELECT count(*) AS n FROM (
            SELECT 1 FROM delivery_attempts d
            WHERE d.endpoint_id = r.endpoint_id AND d.status IN ('pending', 'retrying') AND d.next_attempt_at <= NOW()
            ORDER BY d.next_attempt_at, d.id
            LIMIT LEAST(r.free, $1::int)) s) d
),
alloc AS (
    SELECT endpoint_id, LEAST(n, $1::int - (SUM(n) OVER w - n)) AS take
    FROM wanted
    WINDOW w AS (ORDER BY tenant_rank, oldest_due, endpoint_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
),
due AS (
    SELECT c.id FROM alloc a
    CROSS JOIN LATERAL (
        SELECT d.id FROM delivery_attempts d
        WHERE d.endpoint_id = a.endpoint_id AND d.status IN ('pending', 'retrying') AND d.next_attempt_at <= NOW()
        ORDER BY d.next_attempt_at, d.id
        LIMIT a.take
        FOR UPDATE SKIP LOCKED) c
    WHERE a.take > 0
)
UPDATE delivery_attempts a
SET status = 'in_flight', locked_by = $2, locked_until = NOW() + make_interval(secs => $3),
    attempt_count = a.attempt_count + 1, lease_seq = a.lease_seq + 1, updated_at = NOW()
WHERE a.id = ANY (ARRAY(SELECT id FROM due))
RETURNING a.id, a.tenant_id, a.event_id, a.endpoint_id, a.attempt_count, a.max_attempts, a.lease_seq`

// Claim leases up to p.Batch due attempts to p.WorkerID for p.Lease.
func (s *Store) Claim(ctx context.Context, p ClaimParams) ([]Claimed, error) {
	capIDs, capVals := p.capArgs()
	rows, err := s.Pool.Query(ctx, claimSQL, p.Batch, p.WorkerID, p.Lease.Seconds(), p.BreakerThreshold, capIDs, capVals)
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

func (p ClaimParams) capArgs() (ids []uuid.UUID, caps []int) {
	ids = make([]uuid.UUID, 0, len(p.Caps))
	caps = make([]int, 0, len(p.Caps))
	for id, n := range p.Caps {
		ids = append(ids, id)
		caps = append(caps, n)
	}
	return ids, caps
}
