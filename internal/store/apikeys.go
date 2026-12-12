package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ErrNotFound is returned when a looked-up row does not exist.
var ErrNotFound = errors.New("store: not found")

// ErrPrefixTaken is returned when an API key prefix collides with an existing one.
var ErrPrefixTaken = errors.New("store: api key prefix already exists")

// APIKey is the lookup view of an api_keys row.
type APIKey struct {
	ID, TenantID uuid.UUID
	KeyHash      []byte
	Scopes       []string
	RevokedAt    *time.Time
}

// The COALESCE repeats the column default because an explicit NULL would bypass
// it; keep the two in sync with migrations/00001_init.sql.
const insertAPIKeySQL = `
INSERT INTO api_keys (tenant_id, name, prefix, key_hash, scopes)
VALUES ($1, $2, $3, $4, COALESCE($5::text[], '{events:write,endpoints:manage,attempts:read,attempts:replay}'))
RETURNING id`

// InsertAPIKey inserts a key; nil scopes use the column default.
func (s *Store) InsertAPIKey(ctx context.Context, tenantID uuid.UUID, name, prefix string, hash []byte, scopes []string) (uuid.UUID, error) {
	var id uuid.UUID
	err := s.Pool.QueryRow(ctx, insertAPIKeySQL, tenantID, name, prefix, hash, scopes).Scan(&id)
	switch {
	case err == nil:
		return id, nil
	case IsUniqueViolation(err, "api_keys_prefix_key"):
		return uuid.Nil, ErrPrefixTaken
	case isFKViolation(err):
		return uuid.Nil, ErrTenantNotFound
	}
	return uuid.Nil, fmt.Errorf("insert api key: %w", err)
}

const getAPIKeyByPrefixSQL = `SELECT id, tenant_id, key_hash, scopes, revoked_at FROM api_keys WHERE prefix = $1`

// GetAPIKeyByPrefix looks up a key by its public prefix.
func (s *Store) GetAPIKeyByPrefix(ctx context.Context, prefix string) (APIKey, error) {
	var k APIKey
	err := s.Pool.QueryRow(ctx, getAPIKeyByPrefixSQL, prefix).Scan(&k.ID, &k.TenantID, &k.KeyHash, &k.Scopes, &k.RevokedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return APIKey{}, ErrNotFound
	}
	if err != nil {
		return APIKey{}, fmt.Errorf("get api key: %w", err)
	}
	return k, nil
}

const touchAPIKeySQL = `
UPDATE api_keys SET last_used_at = NOW()
WHERE id = $1 AND (last_used_at IS NULL OR last_used_at < NOW() - interval '1 minute')`

// TouchAPIKey updates last_used_at at most once a minute. It reports whether a row was updated.
func (s *Store) TouchAPIKey(ctx context.Context, id uuid.UUID) (bool, error) {
	tag, err := s.Pool.Exec(ctx, touchAPIKeySQL, id)
	if err != nil {
		return false, fmt.Errorf("touch api key: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
