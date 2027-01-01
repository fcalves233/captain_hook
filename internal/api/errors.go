package api

import (
	"errors"
	"net/http"

	"github.com/fcalves233/captain_hook/internal/httpx"
	"github.com/fcalves233/captain_hook/internal/ingest"
	"github.com/fcalves233/captain_hook/internal/store"
)

// writeError maps domain errors to API errors. Unexpected errors are logged
// and reported as 500 without their text.
func (s *Server) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var ve *ingest.ValidationError
	var mbe *http.MaxBytesError
	switch {
	case errors.As(err, &ve):
		httpx.Error(w, http.StatusBadRequest, "invalid_request", ve.Msg)
	case errors.As(err, &mbe), errors.Is(err, ingest.ErrPayloadTooLarge):
		httpx.Error(w, http.StatusRequestEntityTooLarge, "payload_too_large", "payload too large")
	case errors.Is(err, ingest.ErrIdempotencyKeyReused):
		httpx.Error(w, http.StatusConflict, "idempotency_key_reused", err.Error())
	case errors.Is(err, store.ErrNotDeadLetter):
		httpx.Error(w, http.StatusConflict, "not_dead_letter", "the attempt is not a dead letter")
	case errors.Is(err, store.ErrEndpointDisabled):
		httpx.Error(w, http.StatusConflict, "endpoint_disabled", "the endpoint is auto-disabled; enable it with replay instead")
	case errors.Is(err, store.ErrNotFound):
		httpx.Error(w, http.StatusNotFound, "not_found", "not found")
	default:
		s.log().ErrorContext(r.Context(), "request failed", "err", err, "request_id", RequestID(r.Context()))
		httpx.Error(w, http.StatusInternalServerError, "internal", "internal error")
	}
}
