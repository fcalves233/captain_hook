package store

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fcalves233/captain_hook/internal/store/pgtest"
)

// db is the fixture of the internal (package store) integration tests. It sets
// state up with plain SQL; the TestMain in store_test.go covers it.
type db struct {
	t  *testing.T
	st *Store
}

func newDB(t *testing.T) *db {
	t.Helper()
	return &db{t: t, st: &Store{Pool: pgtest.Pool(t)}}
}

func (d *db) exec(sql string, args ...any) int64 {
	d.t.Helper()
	tag, err := d.st.Pool.Exec(d.t.Context(), sql, args...)
	if err != nil {
		d.t.Fatal(err)
	}
	return tag.RowsAffected()
}

func (d *db) tenant() uuid.UUID {
	d.t.Helper()
	id, err := d.st.InsertTenant(d.t.Context(), "t")
	if err != nil {
		d.t.Fatal(err)
	}
	return id
}

func (d *db) endpoint(tenant uuid.UUID, maxConcurrency int) uuid.UUID {
	d.t.Helper()
	var id uuid.UUID
	err := d.st.Pool.QueryRow(d.t.Context(), `
		INSERT INTO endpoints (tenant_id, url, secret_enc, secret_key_version, max_concurrency)
		VALUES ($1, 'https://example.com/', '\x00', 1, $2) RETURNING id`, tenant, maxConcurrency).Scan(&id)
	if err != nil {
		d.t.Fatal(err)
	}
	return id
}

// attempts queues n pending attempts on an endpoint, due age ago.
func (d *db) attempts(tenant, endpoint uuid.UUID, n int, age time.Duration) {
	d.t.Helper()
	d.exec(`
		WITH ev AS (
		    INSERT INTO events (tenant_id, request_hash, event_type, payload_raw, occurred_at)
		    SELECT $1, '\x00', 't', '{}', NOW() FROM generate_series(1, $3)
		    RETURNING id)
		INSERT INTO delivery_attempts (tenant_id, event_id, endpoint_id, next_attempt_at)
		SELECT $1, id, $2, NOW() - $4::interval FROM ev`, tenant, endpoint, n, age)
}

func (d *db) claim(batch int, caps map[uuid.UUID]int) []Claimed {
	d.t.Helper()
	return d.claimAs("w", batch, caps)
}

func (d *db) claimAs(worker string, batch int, caps map[uuid.UUID]int) []Claimed {
	d.t.Helper()
	c, err := d.st.Claim(d.t.Context(), ClaimParams{
		WorkerID: worker, Batch: batch, Lease: 30 * time.Second, BreakerThreshold: 10, Caps: caps,
	})
	if err != nil {
		d.t.Fatal(err)
	}
	return c
}

func perEndpoint(cs []Claimed) map[uuid.UUID]int {
	out := map[uuid.UUID]int{}
	for _, c := range cs {
		out[c.EndpointID]++
	}
	return out
}

func (d *db) int(sql string, args ...any) int {
	d.t.Helper()
	var n int
	if err := d.st.Pool.QueryRow(d.t.Context(), sql, args...).Scan(&n); err != nil {
		d.t.Fatal(err)
	}
	return n
}

// inFlight puts one new attempt of the endpoint in flight without going through
// the claim query (which would refuse an open breaker).
func (d *db) inFlight(tenant, endpoint uuid.UUID) Claimed {
	d.t.Helper()
	c := Claimed{TenantID: tenant, EndpointID: endpoint}
	err := d.st.Pool.QueryRow(d.t.Context(), `
		WITH ev AS (
		    INSERT INTO events (tenant_id, request_hash, event_type, payload_raw, occurred_at)
		    VALUES ($1, '\x00', 't', '{}', NOW()) RETURNING id)
		INSERT INTO delivery_attempts (tenant_id, event_id, endpoint_id, status, attempt_count, lease_seq, locked_by, locked_until)
		SELECT $1, id, $2, 'in_flight', 1, 1, 'w', NOW() + interval '30 seconds' FROM ev
		RETURNING id, event_id, attempt_count, max_attempts, lease_seq`, tenant, endpoint).
		Scan(&c.AttemptID, &c.EventID, &c.AttemptCount, &c.MaxAttempts, &c.LeaseSeq)
	if err != nil {
		d.t.Fatal(err)
	}
	return c
}

type endpointRow struct {
	Active       bool
	Failures     int
	FailingSince *time.Time
	OpenFor      *float64 // seconds until disabled_until; nil when unset
	Until        *time.Time
	Trips        int
	AutoDisabled *time.Time
	Reason       *string
	UpdatedAt    time.Time
}

func (d *db) ep(id uuid.UUID) endpointRow {
	d.t.Helper()
	var e endpointRow
	err := d.st.Pool.QueryRow(d.t.Context(), `
		SELECT is_active, consecutive_failures, failing_since, EXTRACT(EPOCH FROM disabled_until - NOW())::float8,
		       disabled_until, breaker_trips, auto_disabled_at, disabled_reason, updated_at
		FROM endpoints WHERE id = $1`, id).
		Scan(&e.Active, &e.Failures, &e.FailingSince, &e.OpenFor, &e.Until, &e.Trips, &e.AutoDisabled, &e.Reason, &e.UpdatedAt)
	if err != nil {
		d.t.Fatal(err)
	}
	return e
}

type attemptRow struct {
	Status    string
	Count     int
	LeaseSeq  int64
	DueIn     float64 // seconds until next_attempt_at
	LastError *string
	Locked    bool
	UpdatedAt time.Time
}

func (d *db) attempt(id uuid.UUID) attemptRow {
	d.t.Helper()
	var a attemptRow
	err := d.st.Pool.QueryRow(d.t.Context(), `
		SELECT status, attempt_count, lease_seq, EXTRACT(EPOCH FROM next_attempt_at - NOW())::float8, last_error,
		       locked_by IS NOT NULL OR locked_until IS NOT NULL, updated_at
		FROM delivery_attempts WHERE id = $1`, id).
		Scan(&a.Status, &a.Count, &a.LeaseSeq, &a.DueIn, &a.LastError, &a.Locked, &a.UpdatedAt)
	if err != nil {
		d.t.Fatal(err)
	}
	return a
}

func (d *db) expire(id uuid.UUID) {
	d.t.Helper()
	d.exec("UPDATE delivery_attempts SET locked_until = NOW() - interval '1 second' WHERE id = $1", id)
}

// claimOne claims a batch and expects exactly one attempt in it.
func (d *db) claimOne() Claimed {
	d.t.Helper()
	c := d.claim(32, nil)
	if len(c) != 1 {
		d.t.Fatalf("claimed %d, want 1", len(c))
	}
	return c[0]
}
