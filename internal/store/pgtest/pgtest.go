// Package pgtest runs integration tests against a real PostgreSQL started with
// testcontainers. Each test package gets one container:
//
//	func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }
//
// Setting CAPTAINHOOK_SKIP_INTEGRATION=1 skips every test that calls DSN or Pool.
package pgtest

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/fcalves233/captain_hook/migrations"
)

var (
	dsn      string
	poolOnce sync.Once
	pool     *pgxpool.Pool
	poolErr  error
)

// Disabled reports whether integration tests are switched off.
func Disabled() bool { return os.Getenv("CAPTAINHOOK_SKIP_INTEGRATION") == "1" }

// Run starts one postgres:18 container, applies the migrations, runs the tests
// and terminates the container. A container failure fails the run; it is never
// silently skipped.
func Run(m *testing.M) int {
	if Disabled() {
		return m.Run()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute) // a ceiling: ~13 packages start containers at once
	ctr, err := postgres.Run(ctx, "postgres:18",
		postgres.WithDatabase("ch"), postgres.WithUsername("ch"), postgres.WithPassword("ch"),
		postgres.BasicWaitStrategies())
	if err != nil {
		cancel()
		fmt.Fprintf(os.Stderr, "pgtest: start postgres: %v\n", err)
		return 1
	}
	defer func() {
		if err := testcontainers.TerminateContainer(ctr); err != nil {
			fmt.Fprintf(os.Stderr, "pgtest: terminate postgres: %v\n", err)
		}
	}()
	dsn, err = ctr.ConnectionString(ctx, "sslmode=disable")
	if err == nil {
		err = migrations.Up(ctx, dsn)
	}
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "pgtest: %v\n", err)
		return 1
	}
	code := m.Run()
	if pool != nil {
		pool.Close()
	}
	return code
}

// DSN returns the container's connection string, skipping the test when
// integration tests are disabled.
func DSN(t testing.TB) string {
	t.Helper()
	if Disabled() {
		t.Skip("integration tests disabled")
	}
	if dsn == "" {
		t.Fatal("pgtest: no database; call pgtest.Run from TestMain")
	}
	return dsn
}

// Pool truncates every table and returns the package's shared pool.
func Pool(t testing.TB) *pgxpool.Pool {
	t.Helper()
	d := DSN(t)
	poolOnce.Do(func() {
		pool, poolErr = pgxpool.New(context.Background(), d)
	})
	if poolErr != nil {
		t.Fatalf("pgtest: pool: %v", poolErr)
	}
	if _, err := pool.Exec(t.Context(), "TRUNCATE tenants, workers RESTART IDENTITY CASCADE"); err != nil {
		t.Fatalf("pgtest: truncate: %v", err)
	}
	return pool
}
