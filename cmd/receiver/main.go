// Command receiver is the demo webhook receiver: it counts deliveries per
// webhook-id so duplicates are visible. Signature verification arrives in M3
// (pkg/verify) and failure profiles in M4.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/fcalves233/captain_hook/internal/config"
	"github.com/fcalves233/captain_hook/internal/httpx"
)

const maxBody = 1 << 20

func main() {
	cfg, err := config.LoadReceiver(os.Getenv)
	if err != nil {
		fmt.Fprintln(os.Stderr, "receiver:", err)
		os.Exit(1)
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := &http.Server{Addr: cfg.Addr, Handler: newHandler(log), ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, 1)
	go func() {
		log.Info("receiver listening", "addr", cfg.Addr)
		errc <- srv.ListenAndServe()
	}()
	select {
	case err := <-errc:
		log.Error("receiver stopped", "err", err)
		stop()
		os.Exit(1)
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("shutdown", "err", err)
	}
}

type receiver struct {
	log    *slog.Logger
	mu     sync.Mutex
	total  int
	counts map[string]int
}

type stats struct {
	Total      int `json:"total"`
	Unique     int `json:"unique"`
	Duplicates int `json:"duplicates"`
}

func newHandler(log *slog.Logger) http.Handler {
	rc := &receiver{log: log, counts: map[string]int{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /{path...}", rc.receive)
	mux.HandleFunc("GET /stats", rc.stats)
	return mux
}

func (rc *receiver) receive(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			httpx.Error(w, http.StatusRequestEntityTooLarge, "payload_too_large", "body larger than 1 MiB")
			return
		}
		rc.log.Warn("cannot read webhook body", "path", r.URL.Path, "err", err)
		httpx.Error(w, http.StatusBadRequest, "invalid_request", "cannot read request body")
		return
	}
	id := r.Header.Get("webhook-id")
	if id == "" {
		httpx.Error(w, http.StatusBadRequest, "invalid_request", "missing webhook-id header")
		return
	}
	var env struct {
		Type string `json:"type"`
	}
	_ = json.Unmarshal(body, &env) // best effort

	rc.mu.Lock()
	rc.total++
	rc.counts[id]++
	count := rc.counts[id]
	rc.mu.Unlock()

	rc.log.Info("webhook received", "webhook_id", id, "path", r.URL.Path, "type", env.Type, "count", count, "duplicate", count > 1)
	w.WriteHeader(http.StatusOK)
}

func (rc *receiver) stats(w http.ResponseWriter, _ *http.Request) {
	rc.mu.Lock()
	s := stats{Total: rc.total, Unique: len(rc.counts)}
	rc.mu.Unlock()
	s.Duplicates = s.Total - s.Unique
	httpx.JSON(w, http.StatusOK, s)
}
