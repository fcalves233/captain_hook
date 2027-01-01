package store

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
)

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
	RateLimitRPS         int
	MaxConcurrency       int
}

const loadJobsSQL = `
SELECT a.id, ev.payload_raw, ev.created_at, en.url,
       en.secret_enc, en.secret_key_version,
       CASE WHEN en.prev_secret_expires_at > NOW() THEN en.prev_secret_enc END,
       CASE WHEN en.prev_secret_expires_at > NOW() THEN en.prev_secret_key_version END,
       en.rate_limit_rps, en.max_concurrency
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
			&j.PrevSecretEnc, &j.PrevSecretKeyVersion, &j.RateLimitRPS, &j.MaxConcurrency); err != nil {
			return nil, fmt.Errorf("load jobs: %w", err)
		}
		out[j.AttemptID] = j
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("load jobs: %w", err)
	}
	return out, nil
}
