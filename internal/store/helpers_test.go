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
