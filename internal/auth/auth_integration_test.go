package auth

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fcalves233/captain_hook/internal/store"
	"github.com/fcalves233/captain_hook/internal/store/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

type fixture struct {
	st     *store.Store
	a      *Authenticator
	tenant uuid.UUID
	touch  chan struct{}
}

func setup(t *testing.T) *fixture {
	t.Helper()
	st := &store.Store{Pool: pgtest.Pool(t)}
	tid, err := st.InsertTenant(t.Context(), "t")
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{st: st, tenant: tid, touch: make(chan struct{}, 16)}
	f.a = &Authenticator{Store: st, touched: func() { f.touch <- struct{}{} }}
	return f
}

// waitTouch waits for the async last_used_at update so it can't outlive the test.
func (f *fixture) waitTouch(t *testing.T) {
	t.Helper()
	select {
	case <-f.touch:
	case <-time.After(5 * time.Second):
		t.Fatal("touch did not run")
	}
}

func TestAuthenticate(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	id, full, err := CreateKey(ctx, f.st, f.tenant, "k", nil)
	if err != nil {
		t.Fatal(err)
	}
	p, err := f.a.Authenticate(ctx, "Bearer "+full)
	if err != nil {
		t.Fatal(err)
	}
	f.waitTouch(t)
	if p.TenantID != f.tenant || p.KeyID != id {
		t.Fatalf("principal %+v", p)
	}
	for _, h := range []string{"bearer " + full, "BEARER " + full, "bEaReR " + full} {
		if _, err := f.a.Authenticate(ctx, h); err != nil {
			t.Errorf("%q: scheme must be case-insensitive: %v", h[:7], err)
			continue
		}
		f.waitTouch(t)
	}
	for _, s := range []string{"events:write", "endpoints:manage", "attempts:read", "attempts:replay"} {
		if !p.Has(s) {
			t.Errorf("default scopes missing %s", s)
		}
	}
	if p.Has("dashboard") {
		t.Error("dashboard granted by default")
	}

	prefix, secret, _ := ParseKey(full)
	other := strings.Repeat("0", 43)
	if secret == other {
		other = strings.Repeat("1", 43)
	}
	cases := map[string]string{
		"wrong secret":   "Bearer ch_" + prefix + "_" + other,
		"unknown prefix": "Bearer ch_ffffffff_" + secret,
		"no scheme":      full,
		"basic scheme":   "Basic " + full,
		"double space":   "Bearer  " + full,
		"empty":          "",
	}
	if prefix == "ffffffff" {
		delete(cases, "unknown prefix")
	}
	for name, h := range cases {
		if _, err := f.a.Authenticate(ctx, h); !errors.Is(err, ErrUnauthorized) {
			t.Errorf("%s: err = %v", name, err)
		}
	}

	if _, err := f.st.Pool.Exec(ctx, "UPDATE api_keys SET revoked_at = NOW() WHERE id = $1", id); err != nil {
		t.Fatal(err)
	}
	if _, err := f.a.Authenticate(ctx, "Bearer "+full); !errors.Is(err, ErrUnauthorized) {
		t.Errorf("revoked: err = %v", err)
	}
}

func TestCreateKeyScopes(t *testing.T) {
	f := setup(t)
	_, full, err := CreateKey(t.Context(), f.st, f.tenant, "k", []string{"attempts:read", "dashboard"})
	if err != nil {
		t.Fatal(err)
	}
	p, err := f.a.Authenticate(t.Context(), "Bearer "+full)
	if err != nil {
		t.Fatal(err)
	}
	f.waitTouch(t)
	if len(p.Scopes) != 2 || !p.Has("dashboard") || p.Has("events:write") {
		t.Fatalf("scopes %v", p.Scopes)
	}
	if _, _, err := CreateKey(t.Context(), f.st, f.tenant, "k", []string{"root"}); err == nil {
		t.Fatal("unknown scope accepted")
	}
	if _, _, err := CreateKey(t.Context(), f.st, uuid.New(), "k", nil); !errors.Is(err, store.ErrTenantNotFound) {
		t.Fatalf("missing tenant: %v", err)
	}
}

func TestRequire(t *testing.T) {
	f := setup(t)
	_, full, err := CreateKey(t.Context(), f.st, f.tenant, "k", []string{"attempts:read"})
	if err != nil {
		t.Fatal(err)
	}
	var got Principal
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, _ = PrincipalFrom(r.Context())
		w.WriteHeader(http.StatusTeapot)
	})

	do := func(scope, header string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		if header != "" {
			req.Header.Set("Authorization", header)
		}
		f.a.Require(scope, next).ServeHTTP(rec, req)
		return rec
	}

	rec := do("attempts:read", "")
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), `"code":"unauthorized"`) ||
		!strings.Contains(rec.Body.String(), "invalid API key") {
		t.Fatalf("no header: %d %s", rec.Code, rec.Body)
	}
	rec = do("events:write", "Bearer "+full)
	f.waitTouch(t)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "API key lacks scope events:write") {
		t.Fatalf("missing scope: %d %s", rec.Code, rec.Body)
	}
	rec = do("attempts:read", "Bearer "+full)
	f.waitTouch(t)
	if rec.Code != http.StatusTeapot || got.TenantID != f.tenant {
		t.Fatalf("allowed: %d %+v", rec.Code, got)
	}
}

func TestTouchThrottle(t *testing.T) {
	f := setup(t)
	id, _, err := CreateKey(t.Context(), f.st, f.tenant, "k", nil)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := f.st.TouchAPIKey(t.Context(), id); err != nil || !ok {
		t.Fatalf("first touch: %v %v", ok, err)
	}
	if ok, err := f.st.TouchAPIKey(t.Context(), id); err != nil || ok {
		t.Fatalf("second touch updated: %v %v", ok, err)
	}
	if _, err := f.st.Pool.Exec(t.Context(), "UPDATE api_keys SET last_used_at = NOW() - interval '2 minutes' WHERE id = $1", id); err != nil {
		t.Fatal(err)
	}
	if ok, err := f.st.TouchAPIKey(t.Context(), id); err != nil || !ok {
		t.Fatalf("touch after a minute: %v %v", ok, err)
	}
}
