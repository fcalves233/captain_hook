package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
)

// ErrTenantNotFound is returned when a referenced tenant does not exist.
var ErrTenantNotFound = errors.New("store: tenant not found")

func isFKViolation(err error) bool {
	code, _ := pgCode(err)
	return code == codeForeignKeyViolation
}

const insertTenantSQL = `INSERT INTO tenants (name) VALUES ($1) RETURNING id`

// InsertTenant creates a tenant.
func (s *Store) InsertTenant(ctx context.Context, name string) (uuid.UUID, error) {
	var id uuid.UUID
	if err := s.Pool.QueryRow(ctx, insertTenantSQL, name).Scan(&id); err != nil {
		return uuid.Nil, fmt.Errorf("insert tenant: %w", err)
	}
	return id, nil
}
