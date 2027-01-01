// Package api serves the JSON HTTP API (SPEC §7).
package api

import (
	"log/slog"
	"net/http"

	"github.com/fcalves233/captain_hook/internal/auth"
	"github.com/fcalves233/captain_hook/internal/httpx"
	"github.com/fcalves233/captain_hook/internal/ingest"
	"github.com/fcalves233/captain_hook/internal/store"
)

// Server holds the API's dependencies.
type Server struct {
	Store  *store.Store
	Auth   *auth.Authenticator
	Ingest *ingest.Service
	Log    *slog.Logger
	// Notify wakes the workers after a replay or an enable; nil means off.
	Notify func()
}

func (s *Server) log() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
}

// Handler returns the API's root handler with middleware applied.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("POST /v1/events", s.Auth.Require("events:write", http.HandlerFunc(s.postEvent)))
	mux.Handle("GET /v1/events/{id}", s.Auth.Require("attempts:read", http.HandlerFunc(s.getEvent)))
	mux.Handle("POST /v1/attempts/{id}/replay", s.Auth.Require(scopeReplay, http.HandlerFunc(s.replayAttempt)))
	mux.Handle("POST /v1/endpoints/{id}/replay", s.Auth.Require(scopeReplay, http.HandlerFunc(s.replayEndpoint)))
	mux.Handle("POST /v1/endpoints/{id}/enable", s.Auth.Require("endpoints:manage", http.HandlerFunc(s.enableEndpoint)))
	mux.HandleFunc("GET /healthz", s.healthz)
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		httpx.Error(w, http.StatusNotFound, "not_found", "route not found")
	})
	return s.recoverer(requestID(s.accessLog(mux)))
}
