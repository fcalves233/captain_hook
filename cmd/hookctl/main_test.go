package main

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/fcalves233/captain_hook/internal/secrets"
	"github.com/fcalves233/captain_hook/internal/store/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

var testKeys = "1:" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32))

type harness struct {
	t    *testing.T
	pool *pgxpool.Pool
	env  map[string]string
}

func newHarness(t *testing.T) *harness {
	pool := pgtest.Pool(t)
	return &harness{t: t, pool: pool, env: map[string]string{
		"CAPTAINHOOK_DATABASE_URL": pgtest.DSN(t),
		"CAPTAINHOOK_KEYS":         testKeys,
		"CAPTAINHOOK_LOG_LEVEL":    "error",
	}}
}

func (h *harness) run(args ...string) (int, map[string]string, string) {
	h.t.Helper()
	var out, errb bytes.Buffer
	code := run(h.t.Context(), args, func(k string) string { return h.env[k] }, &out, &errb)
	kv := map[string]string{}
	sc := bufio.NewScanner(&out)
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), "=")
		if !ok {
			h.t.Fatalf("stdout line is not key=value: %q", sc.Text())
		}
		kv[k] = v
	}
	return code, kv, errb.String()
}

func (h *harness) mustRun(args ...string) map[string]string {
	h.t.Helper()
	code, kv, stderr := h.run(args...)
	if code != 0 {
		h.t.Fatalf("%v: exit %d: %s", args, code, stderr)
	}
	return kv
}

func (h *harness) count(sql string, args ...any) int {
	h.t.Helper()
	var n int
	if err := h.pool.QueryRow(h.t.Context(), sql, args...).Scan(&n); err != nil {
		h.t.Fatal(err)
	}
	return n
}

func TestBootstrapFlow(t *testing.T) {
	h := newHarness(t)
	h.env["CAPTAINHOOK_ALLOW_HTTP"] = "true"

	tenant := h.mustRun("tenant", "create", "--name", "acme")["tenant_id"]
	if _, err := uuid.Parse(tenant); err != nil {
		t.Fatalf("tenant_id %q", tenant)
	}
	key := h.mustRun("apikey", "create", "--tenant", tenant, "--name", "ci", "--scopes", "events:write,attempts:read")
	if !strings.HasPrefix(key["api_key"], "ch_") || key["api_key_id"] == "" {
		t.Fatalf("apikey output %v", key)
	}
	ep := h.mustRun("endpoint", "create", "--tenant", tenant, "--url", "http://localhost:9000/x",
		"--types", "invoice.paid, invoice.void", "--description", "d", "--rps", "5", "--concurrency", "2")
	epID, err := uuid.Parse(ep["endpoint_id"])
	if err != nil || !strings.HasPrefix(ep["endpoint_secret"], "whsec_") {
		t.Fatalf("endpoint output %v", ep)
	}

	if h.count("SELECT count(*) FROM tenants WHERE id = $1", tenant) != 1 ||
		h.count("SELECT count(*) FROM api_keys WHERE tenant_id = $1 AND scopes = '{events:write,attempts:read}'", tenant) != 1 ||
		h.count("SELECT count(*) FROM endpoints WHERE id = $1 AND rate_limit_rps = 5 AND max_concurrency = 2 AND subscribed_event_types = '{invoice.paid,invoice.void}'", epID) != 1 {
		t.Fatal("rows missing")
	}

	var ct []byte
	var ver int
	if err := h.pool.QueryRow(t.Context(), "SELECT secret_enc, secret_key_version FROM endpoints WHERE id = $1", epID).Scan(&ct, &ver); err != nil {
		t.Fatal(err)
	}
	kr, err := secrets.ParseKeyring(testKeys, 1)
	if err != nil {
		t.Fatal(err)
	}
	pt, err := kr.Decrypt(ct, ver, epID[:])
	if err != nil || string(pt) != ep["endpoint_secret"] {
		t.Fatalf("decrypt: %q %v", pt, err)
	}
}

func TestEndpointValidation(t *testing.T) {
	h := newHarness(t)
	tenant := h.mustRun("tenant", "create", "--name", "acme")["tenant_id"]
	for _, u := range []string{"ftp://example.com/", "http://example.com/", "https://u:p@example.com/"} {
		if code, _, _ := h.run("endpoint", "create", "--tenant", tenant, "--url", u); code != 1 {
			t.Errorf("url %q: exit %d, want 1", u, code)
		}
	}
	if code, _, _ := h.run("endpoint", "create", "--tenant", tenant, "--url", "https://example.com/", "--types", "bad type"); code != 1 {
		t.Errorf("bad type: exit %d", code)
	}
	if code, _, _ := h.run("endpoint", "create", "--tenant", uuid.NewString(), "--url", "https://example.com/"); code != 1 {
		t.Errorf("missing tenant: exit %d", code)
	}
	delete(h.env, "CAPTAINHOOK_KEYS")
	code, _, stderr := h.run("endpoint", "create", "--tenant", tenant, "--url", "https://example.com/")
	if code != 1 || !strings.Contains(stderr, "CAPTAINHOOK_KEYS is required") {
		t.Errorf("no keys: exit %d %s", code, stderr)
	}
	if h.count("SELECT count(*) FROM endpoints") != 0 {
		t.Fatal("an invalid endpoint was inserted")
	}
}

func TestAPIKeyValidation(t *testing.T) {
	h := newHarness(t)
	tenant := h.mustRun("tenant", "create", "--name", "acme")["tenant_id"]
	if code, _, _ := h.run("apikey", "create", "--tenant", tenant, "--name", "k", "--scopes", "events:write,root"); code != 1 {
		t.Errorf("unknown scope: exit %d", code)
	}
	if code, _, _ := h.run("apikey", "create", "--tenant", uuid.NewString(), "--name", "k"); code != 1 {
		t.Errorf("missing tenant: exit %d", code)
	}
}

func TestUsage(t *testing.T) {
	h := newHarness(t)
	for _, args := range [][]string{
		{},
		{"tenant"},
		{"tenant", "explode"},
		{"tenant", "create"},
		{"tenant", "create", "--bogus"},
		{"apikey", "create", "--tenant", "not-a-uuid", "--name", "k"},
		{"seed"},
	} {
		if code, _, _ := h.run(args...); code != 2 {
			t.Errorf("%v: exit %d, want 2", args, code)
		}
	}
}

func TestMigrateStatus(t *testing.T) {
	h := newHarness(t)
	delete(h.env, "CAPTAINHOOK_KEYS")
	kv := h.mustRun("migrate", "status")
	if len(kv) == 0 {
		t.Fatal("no status output")
	}
	h.mustRun("migrate", "up")
}

func TestSeed(t *testing.T) {
	h := newHarness(t)
	h.env["CAPTAINHOOK_ALLOW_HTTP"] = "true"
	kv := h.mustRun("seed", "--receiver-url", "http://receiver:9000/demo")
	for _, k := range []string{"tenant_id", "api_key_id", "api_key", "endpoint_id", "endpoint_secret", "curl"} {
		if kv[k] == "" {
			t.Errorf("seed output missing %s", k)
		}
	}
	if !strings.Contains(kv["curl"], "http://localhost:8080/v1/events") || !strings.Contains(kv["curl"], kv["api_key"]) {
		t.Errorf("curl line %q", kv["curl"])
	}
	if h.count("SELECT count(*) FROM api_keys WHERE 'dashboard' = ANY(scopes)") != 1 {
		t.Error("seed key lacks dashboard scope")
	}
	h.mustRun("seed", "--receiver-url", "http://receiver:9000/demo")
	if h.count("SELECT count(*) FROM tenants WHERE name = 'demo'") != 2 {
		t.Error("second seed did not create a second tenant")
	}
}

func TestEndpointConcurrencyLimit(t *testing.T) {
	h := newHarness(t)
	tenant := h.mustRun("tenant", "create", "--name", "acme")["tenant_id"]
	code, _, stderr := h.run("endpoint", "create", "--tenant", tenant, "--url", "https://example.com/", "--concurrency", "65")
	if code != 1 || !strings.Contains(stderr, "concurrency must be at most 64") {
		t.Fatalf("65: exit %d %s", code, stderr)
	}
	if n := h.count("SELECT count(*) FROM endpoints"); n != 0 {
		t.Fatalf("%d endpoints inserted", n)
	}
	h.mustRun("endpoint", "create", "--tenant", tenant, "--url", "https://example.com/", "--concurrency", "64")
	if n := h.count("SELECT count(*) FROM endpoints WHERE max_concurrency = 64"); n != 1 {
		t.Fatalf("%d endpoints with 64", n)
	}
}
