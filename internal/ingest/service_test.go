package ingest

import (
	"bytes"
	"encoding/base64"
	"errors"
	"os"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/fcalves233/captain_hook/internal/endpoints"
	"github.com/fcalves233/captain_hook/internal/secrets"
	"github.com/fcalves233/captain_hook/internal/store"
	"github.com/fcalves233/captain_hook/internal/store/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

type fx struct {
	st  *store.Store
	svc *Service
	kr  *secrets.Keyring
}

func setup(t *testing.T) *fx {
	t.Helper()
	st := &store.Store{Pool: pgtest.Pool(t)}
	kr, err := secrets.ParseKeyring("1:"+base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{3}, 32)), 1)
	if err != nil {
		t.Fatal(err)
	}
	return &fx{st: st, svc: &Service{Store: st}, kr: kr}
}

func (f *fx) tenant(t *testing.T) uuid.UUID {
	t.Helper()
	id, err := f.st.InsertTenant(t.Context(), "t")
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (f *fx) endpoint(t *testing.T, tenant uuid.UUID, types ...string) uuid.UUID {
	t.Helper()
	id, _, err := endpoints.Create(t.Context(), f.st, f.kr, endpoints.Params{TenantID: tenant, URL: "https://example.com/", EventTypes: types}, false)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (f *fx) attemptEndpoints(t *testing.T, event uuid.UUID) map[uuid.UUID]bool {
	t.Helper()
	rows, err := f.st.Pool.Query(t.Context(), "SELECT endpoint_id FROM delivery_attempts WHERE event_id = $1 AND status = 'pending'", event)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[uuid.UUID]bool{}
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		out[id] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestFanOutSubscriptions(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	tn := f.tenant(t)
	all := f.endpoint(t, tn)
	match := f.endpoint(t, tn, "invoice.paid", "other")
	_ = f.endpoint(t, tn, "invoice.void")
	inactive := f.endpoint(t, tn)
	deleted := f.endpoint(t, tn)
	otherTenant := f.endpoint(t, f.tenant(t))
	if _, err := f.st.Pool.Exec(ctx, "UPDATE endpoints SET is_active = false WHERE id = $1", inactive); err != nil {
		t.Fatal(err)
	}
	if _, err := f.st.Pool.Exec(ctx, "UPDATE endpoints SET is_active = false, deleted_at = NOW() WHERE id = $1", deleted); err != nil {
		t.Fatal(err)
	}

	res, err := f.svc.Ingest(ctx, tn, "", []byte(`{"type":"invoice.paid","data":{}}`))
	if err != nil {
		t.Fatal(err)
	}
	if !res.Created || res.Attempts != 2 {
		t.Fatalf("result %+v", res)
	}
	got := f.attemptEndpoints(t, res.EventID)
	if len(got) != 2 || !got[all] || !got[match] || got[otherTenant] {
		t.Fatalf("attempts for %v", got)
	}

	var payload []byte
	if err := f.st.Pool.QueryRow(ctx, "SELECT payload_raw FROM events WHERE id = $1", res.EventID).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(payload, []byte(`{"type":"invoice.paid","timestamp":"`)) {
		t.Fatalf("payload %s", payload)
	}
}

func TestNoEndpoints(t *testing.T) {
	f := setup(t)
	res, err := f.svc.Ingest(t.Context(), f.tenant(t), "", []byte(`{"type":"a","data":{}}`))
	if err != nil || !res.Created || res.Attempts != 0 {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestIdempotency(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	tn := f.tenant(t)
	f.endpoint(t, tn)
	body := []byte(`{"type":"a","data":{"n":1}}`)

	first, err := f.svc.Ingest(ctx, tn, "k1", body)
	if err != nil || !first.Created || first.Attempts != 1 {
		t.Fatalf("first %+v %v", first, err)
	}
	f.endpoint(t, tn) // a new endpoint must not get an attempt on the repeat
	again, err := f.svc.Ingest(ctx, tn, "k1", body)
	if err != nil || again.Created || again.EventID != first.EventID || again.Attempts != 1 {
		t.Fatalf("repeat %+v %v", again, err)
	}

	if _, err := f.svc.Ingest(ctx, tn, "k1", []byte(`{"type":"a","data":{"n":2}}`)); !errors.Is(err, ErrIdempotencyKeyReused) {
		t.Fatalf("different body: %v", err)
	}
	if _, err := f.svc.Ingest(ctx, tn, "k1", []byte(`{"type":"a", "data":{"n":1}}`)); !errors.Is(err, ErrIdempotencyKeyReused) {
		t.Fatalf("different whitespace: %v", err)
	}

	other, err := f.svc.Ingest(ctx, f.tenant(t), "k1", body)
	if err != nil || !other.Created || other.EventID == first.EventID {
		t.Fatalf("other tenant %+v %v", other, err)
	}

	noKey1, _ := f.svc.Ingest(ctx, tn, "", body)
	noKey2, _ := f.svc.Ingest(ctx, tn, "", body)
	if noKey1.EventID == noKey2.EventID || !noKey2.Created {
		t.Fatal("events without a key were deduplicated")
	}
}

func TestConcurrentSameKey(t *testing.T) {
	f := setup(t)
	tn := f.tenant(t)
	f.endpoint(t, tn)
	body := []byte(`{"type":"a","data":{}}`)

	const n = 16
	results := make([]Result, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results[i], errs[i] = f.svc.Ingest(t.Context(), tn, "same", body)
		}()
	}
	close(start)
	wg.Wait()

	created := 0
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("goroutine %d: %v", i, errs[i])
		}
		if results[i].EventID != results[0].EventID {
			t.Fatal("different event ids")
		}
		if results[i].Created {
			created++
		}
	}
	if created != 1 {
		t.Fatalf("created = %d", created)
	}
	var rows int
	if err := f.st.Pool.QueryRow(t.Context(), "SELECT count(*) FROM events").Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("event rows = %d %v", rows, err)
	}
}

func TestNotifyHook(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	tn, noEndpoints := f.tenant(t), f.tenant(t)
	f.endpoint(t, tn)
	calls := 0
	f.svc.Notify = func() { calls++ }
	body := []byte(`{"type":"a","data":{}}`)

	if _, err := f.svc.Ingest(ctx, tn, "k", body); err != nil || calls != 1 {
		t.Fatalf("new event: %d calls, %v", calls, err)
	}
	if _, err := f.svc.Ingest(ctx, tn, "k", body); err != nil || calls != 1 {
		t.Fatalf("idempotent repeat: %d calls, %v", calls, err)
	}
	if _, err := f.svc.Ingest(ctx, tn, "", []byte(`{"type":"a","data":[]}`)); err == nil || calls != 1 {
		t.Fatalf("validation error: %d calls, %v", calls, err)
	}
	if _, err := f.svc.Ingest(ctx, noEndpoints, "", body); err != nil || calls != 1 {
		t.Fatalf("event without attempts: %d calls, %v", calls, err)
	}
}
