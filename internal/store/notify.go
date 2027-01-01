package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// NotifyChannel is the LISTEN/NOTIFY channel that wakes workers (SPEC §5.1).
const NotifyChannel = "captainhook_work"

const (
	notifySQL = `SELECT pg_notify('` + NotifyChannel + `', '')`
	listenSQL = `LISTEN ` + NotifyChannel
)

const closeTimeout = 2 * time.Second

// Connect opens a dedicated connection, outside the pool.
func (s *Store) Connect(ctx context.Context) (*pgx.Conn, error) {
	conn, err := pgx.ConnectConfig(ctx, s.Pool.Config().ConnConfig.Copy())
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	return conn, nil
}

// Notify wakes every listening worker. Never call it inside an ingest
// transaction: committing one that issued NOTIFY takes a database-wide lock.
func (s *Store) Notify(ctx context.Context, db DBTX) error {
	if _, err := db.Exec(ctx, notifySQL); err != nil {
		return fmt.Errorf("notify: %w", err)
	}
	return nil
}

// Listen subscribes on a dedicated connection. It calls onReady once the
// subscription is active and onNotify for every notification, and blocks until
// ctx is done or the connection fails. Notifications sent while no connection
// is listening are lost, so onReady should be treated as a wake-up too.
func (s *Store) Listen(ctx context.Context, onReady, onNotify func()) error {
	conn, err := s.Connect(ctx)
	if err != nil {
		return err
	}
	defer func() { // closing the connection also unsubscribes
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
		defer cancel()
		_ = conn.Close(cctx)
	}()
	if _, err := conn.Exec(ctx, listenSQL); err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	onReady()
	for {
		if _, err := conn.WaitForNotification(ctx); err != nil {
			return fmt.Errorf("wait for notification: %w", err)
		}
		onNotify()
	}
}
