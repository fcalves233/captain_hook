package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// NewEvent is the data inserted for an ingested event.
type NewEvent struct {
	ID, TenantID   uuid.UUID
	IdempotencyKey *string
	RequestHash    []byte
	EventType      string
	PayloadRaw     []byte
	OccurredAt     time.Time
}

const insertEventSQL = `
INSERT INTO events (id, tenant_id, idempotency_key, request_hash, event_type, payload_raw, occurred_at)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
RETURNING id`

// InsertEvent inserts an event idempotently. inserted is false when an event
// with the same (tenant, idempotency key) already exists.
func InsertEvent(ctx context.Context, db DBTX, e NewEvent) (inserted bool, err error) {
	var id uuid.UUID
	err = db.QueryRow(ctx, insertEventSQL, e.ID, e.TenantID, e.IdempotencyKey, e.RequestHash, e.EventType, e.PayloadRaw, e.OccurredAt).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("insert event: %w", err)
	}
	return true, nil
}

const getEventByKeySQL = `SELECT id, request_hash FROM events WHERE tenant_id = $1 AND idempotency_key = $2`

// GetEventByIdempotencyKey returns the id and request hash of an existing event.
func GetEventByIdempotencyKey(ctx context.Context, db DBTX, tenantID uuid.UUID, key string) (uuid.UUID, []byte, error) {
	var id uuid.UUID
	var hash []byte
	err := db.QueryRow(ctx, getEventByKeySQL, tenantID, key).Scan(&id, &hash)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, nil, ErrNotFound
	}
	if err != nil {
		return uuid.Nil, nil, fmt.Errorf("get event by idempotency key: %w", err)
	}
	return id, hash, nil
}

const fanOutSQL = `
INSERT INTO delivery_attempts (tenant_id, event_id, endpoint_id)
SELECT e.tenant_id, $1, e.id
FROM endpoints e
WHERE e.tenant_id = $2
  AND e.is_active
  AND (cardinality(e.subscribed_event_types) = 0 OR $3 = ANY (e.subscribed_event_types))
ON CONFLICT (event_id, endpoint_id) DO NOTHING`

// FanOut inserts one pending attempt per matching active endpoint and returns how many.
func FanOut(ctx context.Context, db DBTX, eventID, tenantID uuid.UUID, eventType string) (int, error) {
	tag, err := db.Exec(ctx, fanOutSQL, eventID, tenantID, eventType)
	if err != nil {
		return 0, fmt.Errorf("fan out: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

const countAttemptsSQL = `SELECT count(*) FROM delivery_attempts WHERE event_id = $1`

// CountAttempts returns the number of attempts of an event.
func CountAttempts(ctx context.Context, db DBTX, eventID uuid.UUID) (int, error) {
	var n int
	if err := db.QueryRow(ctx, countAttemptsSQL, eventID).Scan(&n); err != nil {
		return 0, fmt.Errorf("count attempts: %w", err)
	}
	return n, nil
}

// Event is an events row as returned by GetEvent.
type Event struct {
	ID             uuid.UUID
	Type           string
	IdempotencyKey *string
	OccurredAt     time.Time
	CreatedAt      time.Time
	Payload        []byte
}

// AttemptView is a delivery_attempts row as shown by the API.
type AttemptView struct {
	ID, EndpointID uuid.UUID
	Status         string
	AttemptCount   int
	MaxAttempts    int
	NextAttemptAt  time.Time
	LastHTTPStatus *int
	LastError      *string
	DeliveredAt    *time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

const getEventSQL = `
SELECT id, event_type, idempotency_key, occurred_at, created_at, payload_raw
FROM events WHERE id = $1 AND tenant_id = $2`

const listAttemptsSQL = `
SELECT id, endpoint_id, status, attempt_count, max_attempts, next_attempt_at,
       last_http_status, last_error, delivered_at, created_at, updated_at
FROM delivery_attempts WHERE event_id = $1 ORDER BY created_at, id`

// GetEvent returns a tenant's event with its attempts, or ErrNotFound.
func (s *Store) GetEvent(ctx context.Context, tenantID, id uuid.UUID) (Event, []AttemptView, error) {
	var e Event
	err := s.Pool.QueryRow(ctx, getEventSQL, id, tenantID).Scan(&e.ID, &e.Type, &e.IdempotencyKey, &e.OccurredAt, &e.CreatedAt, &e.Payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return Event{}, nil, ErrNotFound
	}
	if err != nil {
		return Event{}, nil, fmt.Errorf("get event: %w", err)
	}
	rows, err := s.Pool.Query(ctx, listAttemptsSQL, id)
	if err != nil {
		return Event{}, nil, fmt.Errorf("list attempts: %w", err)
	}
	defer rows.Close()
	attempts := []AttemptView{}
	for rows.Next() {
		var a AttemptView
		if err := rows.Scan(&a.ID, &a.EndpointID, &a.Status, &a.AttemptCount, &a.MaxAttempts, &a.NextAttemptAt,
			&a.LastHTTPStatus, &a.LastError, &a.DeliveredAt, &a.CreatedAt, &a.UpdatedAt); err != nil {
			return Event{}, nil, fmt.Errorf("scan attempt: %w", err)
		}
		attempts = append(attempts, a)
	}
	if err := rows.Err(); err != nil {
		return Event{}, nil, fmt.Errorf("list attempts: %w", err)
	}
	return e, attempts, nil
}
