package store

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

// NewEndpoint is the data needed to insert an endpoint.
type NewEndpoint struct {
	ID, TenantID     uuid.UUID
	URL, Description string
	EventTypes       []string // empty = all types
	SecretEnc        []byte
	SecretKeyVersion int
	RateLimitRPS     int
	MaxConcurrency   int
}

const insertEndpointSQL = `
INSERT INTO endpoints (id, tenant_id, url, description, subscribed_event_types, secret_enc, secret_key_version,
                       rate_limit_rps, max_concurrency)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`

// InsertEndpoint inserts an endpoint with an application-side id.
func (s *Store) InsertEndpoint(ctx context.Context, e NewEndpoint) error {
	types := e.EventTypes
	if types == nil {
		types = []string{}
	}
	_, err := s.Pool.Exec(ctx, insertEndpointSQL, e.ID, e.TenantID, e.URL, e.Description, types,
		e.SecretEnc, e.SecretKeyVersion, e.RateLimitRPS, e.MaxConcurrency)
	if isFKViolation(err) {
		return ErrTenantNotFound
	}
	if err != nil {
		return fmt.Errorf("insert endpoint: %w", err)
	}
	return nil
}
