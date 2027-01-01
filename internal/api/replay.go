package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/fcalves233/captain_hook/internal/auth"
	"github.com/fcalves233/captain_hook/internal/httpx"
)

const (
	scopeReplay = "attempts:replay"

	// maxOptionsBytes bounds the small option bodies of the replay and enable routes.
	maxOptionsBytes = 4096

	// bulkWriteTimeout replaces the server's WriteTimeout for routes that may
	// replay a large dead-letter queue.
	bulkWriteTimeout = 60 * time.Second
)

// replayRequest parses what the replay and enable routes share: the id in the
// path and the optional JSON body. It answers the request and returns false if
// either is invalid.
func (s *Server) replayRequest(w http.ResponseWriter, r *http.Request, what string, opts any) (uuid.UUID, bool) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		httpx.Error(w, http.StatusBadRequest, "invalid_request", what+" id must be a UUID")
		return uuid.Nil, false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxOptionsBytes))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			s.writeError(w, r, err)
		} else {
			httpx.Error(w, http.StatusBadRequest, "invalid_request", "cannot read request body")
		}
		return uuid.Nil, false
	}
	if err := decodeOptions(body, opts); err != nil {
		httpx.Error(w, http.StatusBadRequest, "invalid_request", "invalid request body: "+err.Error())
		return uuid.Nil, false
	}
	return id, true
}

// decodeOptions decodes an optional JSON object. An empty body means defaults;
// unknown fields and trailing data are errors.
func decodeOptions(body []byte, opts any) error {
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		return nil
	}
	if body[0] != '{' {
		return errors.New("must be a JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(opts); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("unexpected data after the JSON object")
	}
	return nil
}

func (s *Server) notify() {
	if s.Notify != nil {
		s.Notify()
	}
}

// extendWrite gives a bulk operation more time than the server's WriteTimeout.
func (s *Server) extendWrite(w http.ResponseWriter, r *http.Request) {
	if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(bulkWriteTimeout)); err != nil {
		s.log().WarnContext(r.Context(), "extend write deadline", "err", err)
	}
}

func (s *Server) replayAttempt(w http.ResponseWriter, r *http.Request) {
	p, _ := auth.PrincipalFrom(r.Context())
	id, ok := s.replayRequest(w, r, "attempt", &struct{}{})
	if !ok {
		return
	}
	if err := s.Store.ReplayAttempt(r.Context(), p.TenantID, id); err != nil {
		s.writeError(w, r, err)
		return
	}
	s.notify()
	httpx.JSON(w, http.StatusOK, struct {
		ID     uuid.UUID `json:"id"`
		Status string    `json:"status"`
	}{id, "pending"})
}

func (s *Server) replayEndpoint(w http.ResponseWriter, r *http.Request) {
	p, _ := auth.PrincipalFrom(r.Context())
	var opts struct {
		Since *time.Time `json:"since"`
	}
	id, ok := s.replayRequest(w, r, "endpoint", &opts)
	if !ok {
		return
	}
	s.extendWrite(w, r)
	n, err := s.Store.ReplayEndpoint(r.Context(), p.TenantID, id, opts.Since)
	if n > 0 || err == nil { // finished batches stay replayed, also on an error
		s.notify()
	}
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	httpx.JSON(w, http.StatusOK, struct {
		Replayed int64 `json:"replayed"`
	}{n})
}

// enableEndpoint needs endpoints:manage (checked by the route), and
// attempts:replay as well when it is asked to replay: managing endpoints must
// not imply replaying.
func (s *Server) enableEndpoint(w http.ResponseWriter, r *http.Request) {
	p, _ := auth.PrincipalFrom(r.Context())
	var opts struct {
		Replay bool `json:"replay"`
	}
	id, ok := s.replayRequest(w, r, "endpoint", &opts)
	if !ok {
		return
	}
	if opts.Replay && !p.Has(scopeReplay) { // before any write: the endpoint stays as it is
		httpx.Error(w, http.StatusForbidden, "forbidden", "API key lacks scope "+scopeReplay+", required to enable with replay")
		return
	}
	s.extendWrite(w, r)
	if err := s.Store.EnableEndpoint(r.Context(), p.TenantID, id); err != nil {
		s.writeError(w, r, err)
		return
	}
	var n int64
	var err error
	if opts.Replay {
		n, err = s.Store.ReplayEndpoint(r.Context(), p.TenantID, id, nil)
	}
	s.notify() // the endpoint is enabled, so there may be work even if the replay failed
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	httpx.JSON(w, http.StatusOK, struct {
		ID       uuid.UUID `json:"id"`
		IsActive bool      `json:"is_active"`
		Replayed int64     `json:"replayed"`
	}{id, true, n})
}
