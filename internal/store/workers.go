package store

import (
	"context"
	"fmt"
)

// The worker registry (SPEC §5.10). It is only used to split rate limits.
const (
	heartbeatSQL = `INSERT INTO workers (id) VALUES ($1) ON CONFLICT (id) DO UPDATE SET heartbeat_at = NOW()`

	deleteDeadWorkersSQL = `DELETE FROM workers WHERE heartbeat_at < NOW() - interval '10 minutes'`

	countLiveWorkersSQL = `SELECT count(*) FROM workers WHERE heartbeat_at > NOW() - interval '30 seconds'`

	deregisterSQL = `DELETE FROM workers WHERE id = $1`
)

// Heartbeat registers or refreshes workerID, forgets workers that have been
// dead for a while and returns how many are live.
func (s *Store) Heartbeat(ctx context.Context, workerID string) (live int, err error) {
	if _, err := s.Pool.Exec(ctx, heartbeatSQL, workerID); err != nil {
		return 0, fmt.Errorf("heartbeat: %w", err)
	}
	if _, err := s.Pool.Exec(ctx, deleteDeadWorkersSQL); err != nil {
		return 0, fmt.Errorf("delete dead workers: %w", err)
	}
	if err := s.Pool.QueryRow(ctx, countLiveWorkersSQL).Scan(&live); err != nil {
		return 0, fmt.Errorf("count live workers: %w", err)
	}
	return live, nil
}

// Deregister removes workerID's row on a graceful shutdown.
func (s *Store) Deregister(ctx context.Context, workerID string) error {
	if _, err := s.Pool.Exec(ctx, deregisterSQL, workerID); err != nil {
		return fmt.Errorf("deregister worker: %w", err)
	}
	return nil
}
