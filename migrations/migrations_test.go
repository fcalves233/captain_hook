package migrations_test

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/fcalves233/captain_hook/internal/store/pgtest"
	"github.com/fcalves233/captain_hook/migrations"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

var tables = []string{"tenants", "api_keys", "endpoints", "events", "delivery_attempts", "workers", "delivery_logs"}

func tableExists(t *testing.T, conn *pgx.Conn, name string) bool {
	t.Helper()
	var exists bool
	if err := conn.QueryRow(t.Context(), "SELECT to_regclass($1) IS NOT NULL", "public."+name).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	return exists
}

func TestUpDownUp(t *testing.T) {
	dsn := pgtest.DSN(t)
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()

	for _, tbl := range tables {
		if !tableExists(t, conn, tbl) {
			t.Errorf("table %s missing after Up", tbl)
		}
	}

	var buf bytes.Buffer
	if err := migrations.Status(ctx, dsn, &buf); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "version=1 state=applied") {
		t.Errorf("status = %q", buf.String())
	}

	if err := migrations.Down(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	for _, tbl := range tables {
		if tableExists(t, conn, tbl) {
			t.Errorf("table %s still exists after Down", tbl)
		}
	}

	if err := migrations.Up(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	if !tableExists(t, conn, "tenants") {
		t.Fatal("tenants missing after second Up")
	}
}

// The services share one database URL, so migrations accept pool settings too.
func TestPoolSettingsInURL(t *testing.T) {
	var buf bytes.Buffer
	if err := migrations.Status(t.Context(), pgtest.DSN(t)+"&pool_max_conns=16", &buf); err != nil {
		t.Fatal(err)
	}
}
