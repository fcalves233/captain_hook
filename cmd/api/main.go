// Command api serves the Captain Hook JSON API.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/fcalves233/captain_hook/internal/api"
	"github.com/fcalves233/captain_hook/internal/auth"
	"github.com/fcalves233/captain_hook/internal/config"
	"github.com/fcalves233/captain_hook/internal/ingest"
	"github.com/fcalves233/captain_hook/internal/notify"
	"github.com/fcalves233/captain_hook/internal/store"
)

func main() {
	cfg, err := config.LoadAPI(os.Getenv)
	if err != nil {
		fmt.Fprintln(os.Stderr, "api:", err)
		os.Exit(1)
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, log); err != nil {
		log.Error("api stopped", "err", err)
		stop()
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg config.API, log *slog.Logger) error {
	st, err := store.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer st.Close()

	// The notifier outlives the server, so the last request's signal still goes
	// out. Deferred after st.Close, it also stops before the pool closes.
	nt := notify.New(st, log)
	nctx, stopNotifier := context.WithCancel(context.WithoutCancel(ctx))
	notifierDone := make(chan struct{})
	go func() { defer close(notifierDone); nt.Run(nctx) }()
	defer func() { stopNotifier(); <-notifierDone }()

	s := &api.Server{
		Store:  st,
		Auth:   &auth.Authenticator{Store: st, Log: log},
		Ingest: &ingest.Service{Store: st, Notify: nt.Signal},
		Log:    log,
		Notify: nt.Signal,
	}
	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errc := make(chan error, 1)
	go func() {
		log.Info("api listening", "addr", cfg.HTTPAddr)
		errc <- srv.ListenAndServe()
	}()

	select {
	case err := <-errc:
		return fmt.Errorf("listen: %w", err)
	case <-ctx.Done():
	}
	log.Info("api shutting down")
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	if err := <-errc; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("listen: %w", err)
	}
	return nil
}
