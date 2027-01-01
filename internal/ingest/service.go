// Package ingest validates events, persists them and fans them out to
// subscribed endpoints in one transaction (SPEC §5.1).
package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/fcalves233/captain_hook/internal/store"
)

// ErrIdempotencyKeyReused is returned when a key is reused with a different body.
var ErrIdempotencyKeyReused = errors.New("idempotency key already used with a different request body")

// Service ingests events.
type Service struct {
	Store *store.Store
	Now   func() time.Time // defaults to time.Now
	// Notify wakes the workers. It is called after the commit, when a new event
	// has at least one attempt; nil means off.
	Notify func()
}

// Result describes an ingested (or repeated) event.
type Result struct {
	EventID  uuid.UUID
	Created  bool
	Attempts int
}

// Ingest validates body and stores the event and its attempts.
func (s *Service) Ingest(ctx context.Context, tenantID uuid.UUID, idempotencyKey string, body []byte) (Result, error) {
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	p, err := parse(body, idempotencyKey, now())
	if err != nil {
		return Result{}, err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return Result{}, fmt.Errorf("event id: %w", err)
	}
	var key *string
	if idempotencyKey != "" {
		key = &idempotencyKey
	}

	var res Result
	err = s.Store.InTx(ctx, func(tx pgx.Tx) error {
		inserted, err := store.InsertEvent(ctx, tx, store.NewEvent{
			ID: id, TenantID: tenantID, IdempotencyKey: key, RequestHash: p.RequestHash,
			EventType: p.Type, PayloadRaw: p.Envelope, OccurredAt: p.OccurredAt,
		})
		if err != nil {
			return err
		}
		if !inserted {
			existing, hash, err := store.GetEventByIdempotencyKey(ctx, tx, tenantID, idempotencyKey)
			if err != nil {
				return err
			}
			if !bytes.Equal(hash, p.RequestHash) {
				return ErrIdempotencyKeyReused
			}
			n, err := store.CountAttempts(ctx, tx, existing)
			if err != nil {
				return err
			}
			res = Result{EventID: existing, Created: false, Attempts: n}
			return nil
		}
		n, err := store.FanOut(ctx, tx, id, tenantID, p.Type)
		if err != nil {
			return err
		}
		res = Result{EventID: id, Created: true, Attempts: n}
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	if s.Notify != nil && res.Created && res.Attempts > 0 {
		s.Notify()
	}
	return res, nil
}
