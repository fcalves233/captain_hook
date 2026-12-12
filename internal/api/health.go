package api

import (
	"context"
	"net/http"
	"time"

	"github.com/fcalves233/captain_hook/internal/httpx"
)

type statusBody struct {
	Status string `json:"status"`
}

func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) {
	httpx.JSON(w, http.StatusOK, statusBody{"ok"})
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.Store.Pool.Ping(ctx); err != nil {
		s.log().WarnContext(r.Context(), "readiness check failed", "err", err, "request_id", RequestID(r.Context()))
		httpx.JSON(w, http.StatusServiceUnavailable, statusBody{"unavailable"})
		return
	}
	httpx.JSON(w, http.StatusOK, statusBody{"ok"})
}
