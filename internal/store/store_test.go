package store_test

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/fcalves233/captain_hook/internal/store"
	"github.com/fcalves233/captain_hook/internal/store/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

func newStore(t *testing.T) *store.Store {
	t.Helper()
	return &store.Store{Pool: pgtest.Pool(t)}
}

func countTenants(t *testing.T, st *store.Store) int {
	t.Helper()
	var n int
	if err := st.Pool.QueryRow(t.Context(), "SELECT count(*) FROM tenants").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestInTxCommits(t *testing.T) {
	st := newStore(t)
	err := st.InTx(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "INSERT INTO tenants (name) VALUES ('a')")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := countTenants(t, st); n != 1 {
		t.Fatalf("count = %d, want 1", n)
	}
}

func TestInTxRollsBack(t *testing.T) {
	st := newStore(t)
	boom := errors.New("boom")
	err := st.InTx(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), "INSERT INTO tenants (name) VALUES ('a')"); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if n := countTenants(t, st); n != 0 {
		t.Fatalf("count = %d, want 0", n)
	}
}

func TestOpen(t *testing.T) {
	st, err := store.Open(context.Background(), pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	st.Close()
}
