package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/fcalves233/captain_hook/internal/breaker"
)

// deadLetterBatch bounds how many attempts one statement dead-letters or
// replays: 100k rows take about 3s, too close to RecordTimeout (SPEC §5.6).
const deadLetterBatch = 5000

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

// breakerFailureSQL counts a failure and opens (or re-opens after a failed
// probe) the breaker only when it is not already open, so requests in flight
// when it tripped don't extend the open period. Right-hand sides see the row's
// pre-update values. $2 = threshold, $3 = auto-disable window.
const breakerFailureSQL = `
UPDATE endpoints
SET consecutive_failures = consecutive_failures + 1,
    failing_since  = COALESCE(failing_since, NOW()),
    disabled_until = CASE WHEN consecutive_failures + 1 >= $2
                           AND (disabled_until IS NULL OR disabled_until <= NOW())
        THEN NOW() + LEAST(interval '1 hour',
                           interval '30 seconds' * power(2, LEAST(breaker_trips, 7)))
        ELSE disabled_until END,
    breaker_trips  = CASE WHEN consecutive_failures + 1 >= $2
                           AND (disabled_until IS NULL OR disabled_until <= NOW())
        THEN breaker_trips + 1 ELSE breaker_trips END,
    updated_at = NOW()
WHERE id = $1
RETURNING new.breaker_trips > old.breaker_trips AS opened,
          is_active AND consecutive_failures >= $2
                    AND failing_since < NOW() - $3::interval AS auto_disable`

const autoDisableSQL = `
UPDATE endpoints
SET is_active = FALSE, auto_disabled_at = NOW(),
    disabled_reason = 'auto-disabled: failing continuously since ' || failing_since,
    updated_at = NOW()
WHERE id = $1 AND is_active`

// deadLetterQueueSQL takes the first batch of a just auto-disabled endpoint's
// queue; the sweeper drains the rest (SPEC §5.8). $2 = batch size.
const deadLetterQueueSQL = `
UPDATE delivery_attempts
SET status = 'dead_letter', last_error = 'endpoint auto-disabled', updated_at = NOW()
WHERE id = ANY (ARRAY(
    SELECT id FROM delivery_attempts
    WHERE endpoint_id = $1 AND status IN ('pending', 'retrying')
    LIMIT $2
    FOR UPDATE SKIP LOCKED))`

// breakerSuccessSQL writes only when there is something to reset, so a healthy
// endpoint's row is never updated on the hot path.
const breakerSuccessSQL = `
UPDATE endpoints
SET consecutive_failures = 0, failing_since = NULL, disabled_until = NULL,
    breaker_trips = 0, updated_at = NOW()
WHERE id = $1 AND (consecutive_failures <> 0 OR disabled_until IS NOT NULL)`

// FailureUpdate describes a failed execution.
type FailureUpdate struct {
	NextStatus string        // "retrying" or "dead_letter"
	Delay      time.Duration // until the next attempt, when retrying
	HTTPStatus *int
	LastError  string
	Breaker    *breaker.Policy // nil = don't touch the breaker
}

// RecordResult says what recording a result changed besides the attempt.
type RecordResult struct {
	LeaseLost     bool // the fenced update matched no row; only the log was written
	BreakerOpened bool
	AutoDisabled  bool
	DeadLettered  int64 // queued attempts dead-lettered by the auto-disable
}

// RecordSuccess marks a claimed attempt delivered, writes its log row and
// closes the endpoint's breaker, in one transaction.
func (s *Store) RecordSuccess(ctx context.Context, c Claimed, httpStatus int, log LogEntry) (RecordResult, error) {
	return s.record(ctx, c, log,
		func(tx pgx.Tx) (int64, error) {
			tag, err := tx.Exec(ctx, recordSuccessSQL, c.AttemptID, c.LeaseSeq, httpStatus)
			return tag.RowsAffected(), err
		},
		func(tx pgx.Tx, _ *RecordResult) error {
			_, err := tx.Exec(ctx, breakerSuccessSQL, c.EndpointID)
			return err
		})
}

// RecordFailure moves a claimed attempt to f.NextStatus, writes its log row and
// counts the failure against the endpoint's breaker, in one transaction.
func (s *Store) RecordFailure(ctx context.Context, c Claimed, f FailureUpdate, log LogEntry) (RecordResult, error) {
	return s.record(ctx, c, log,
		func(tx pgx.Tx) (int64, error) {
			tag, err := tx.Exec(ctx, recordFailureSQL, c.AttemptID, c.LeaseSeq, f.NextStatus, f.Delay.Seconds(), f.HTTPStatus, f.LastError)
			return tag.RowsAffected(), err
		},
		func(tx pgx.Tx, res *RecordResult) error {
			if f.Breaker == nil {
				return nil
			}
			return breakerFailure(ctx, tx, c, *f.Breaker, res)
		})
}

func breakerFailure(ctx context.Context, tx pgx.Tx, c Claimed, p breaker.Policy, res *RecordResult) error {
	var disable bool
	err := tx.QueryRow(ctx, breakerFailureSQL, c.EndpointID, p.Threshold, p.AutoDisableAfter).Scan(&res.BreakerOpened, &disable)
	if err != nil || !disable {
		return err
	}
	tag, err := tx.Exec(ctx, autoDisableSQL, c.EndpointID)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	res.AutoDisabled = true
	tag, err = tx.Exec(ctx, deadLetterQueueSQL, c.EndpointID, deadLetterBatch)
	res.DeadLettered = tag.RowsAffected()
	return err
}

// record runs the fenced attempt update, the log insert and then the breaker
// statements: the endpoint row is locked only at the very end. A lost lease
// still writes the log, but never touches the breaker.
func (s *Store) record(ctx context.Context, c Claimed, log LogEntry,
	update func(pgx.Tx) (int64, error), breakerUpdate func(pgx.Tx, *RecordResult) error) (RecordResult, error) {
	var res RecordResult
	err := s.InTx(ctx, func(tx pgx.Tx) error {
		n, err := update(tx)
		if err != nil {
			return fmt.Errorf("record attempt: %w", err)
		}
		res.LeaseLost = n == 0
		if err := insertDeliveryLog(ctx, tx, c, log, res.LeaseLost); err != nil {
			return err
		}
		if res.LeaseLost {
			return nil
		}
		if err := breakerUpdate(tx, &res); err != nil {
			return fmt.Errorf("record breaker: %w", err)
		}
		return nil
	})
	if err != nil {
		return RecordResult{}, err // rolled back: nothing of res happened
	}
	return res, nil
}
