// Package migrations embeds the SQL schema migrations and applies them with goose.
// Migrations are applied only by `hookctl migrate`, never on service startup.
package migrations

import (
	"context"
	"embed"
	"fmt"
	"io"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

// FS holds the migration files at its root.
//
//go:embed *.sql
var FS embed.FS

func withProvider(ctx context.Context, dsn string, fn func(*goose.Provider) error) (err error) {
	// Parsed like the services do, so they can share one URL: pool settings such
	// as pool_max_conns would otherwise reach Postgres, which rejects them.
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return fmt.Errorf("parse database URL: %w", err)
	}
	db := stdlib.OpenDB(*cfg.ConnConfig)
	defer func() {
		if cerr := db.Close(); cerr != nil && err == nil {
			err = fmt.Errorf("close database: %w", cerr)
		}
	}()
	if err := db.PingContext(ctx); err != nil {
		return fmt.Errorf("ping database: %w", err)
	}
	p, err := goose.NewProvider(goose.DialectPostgres, db, FS)
	if err != nil {
		return fmt.Errorf("goose provider: %w", err)
	}
	return fn(p)
}

// Up applies every pending migration.
func Up(ctx context.Context, dsn string) error {
	return withProvider(ctx, dsn, func(p *goose.Provider) error {
		if _, err := p.Up(ctx); err != nil {
			return fmt.Errorf("migrate up: %w", err)
		}
		return nil
	})
}

// Down rolls back the most recent migration.
func Down(ctx context.Context, dsn string) error {
	return withProvider(ctx, dsn, func(p *goose.Provider) error {
		if _, err := p.Down(ctx); err != nil {
			return fmt.Errorf("migrate down: %w", err)
		}
		return nil
	})
}

// Status writes one line per migration: its version and state.
func Status(ctx context.Context, dsn string, w io.Writer) error {
	return withProvider(ctx, dsn, func(p *goose.Provider) error {
		st, err := p.Status(ctx)
		if err != nil {
			return fmt.Errorf("migrate status: %w", err)
		}
		for _, s := range st {
			if _, err := fmt.Fprintf(w, "version=%d state=%s\n", s.Source.Version, s.State); err != nil {
				return err
			}
		}
		return nil
	})
}
