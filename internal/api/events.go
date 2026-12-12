package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/fcalves233/captain_hook/internal/auth"
	"github.com/fcalves233/captain_hook/internal/httpx"
)

// maxRequestBytes bounds the ingest request body (300 KiB, above the 256 KB envelope limit).
const maxRequestBytes = 307200

type ingestResponse struct {
	ID       uuid.UUID `json:"id"`
	Attempts int       `json:"attempts"`
}

func (s *Server) postEvent(w http.ResponseWriter, r *http.Request) {
	p, _ := auth.PrincipalFrom(r.Context())
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBytes))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			s.writeError(w, r, err)
			return
		}
		// The client is slow or gone (read timeout, reset, short body): its
		// fault, not ours, so no 500 and no error log.
		httpx.Error(w, http.StatusBadRequest, "invalid_request", "cannot read request body")
		return
	}
	res, err := s.Ingest.Ingest(r.Context(), p.TenantID, r.Header.Get("Idempotency-Key"), body)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	status := http.StatusOK
	if res.Created {
		status = http.StatusAccepted
	}
	httpx.JSON(w, status, ingestResponse{ID: res.EventID, Attempts: res.Attempts})
}

// eventHead is the event response without payload and attempts. The payload
// is spliced in by hand because encoding/json compacts a RawMessage, and the
// API promises the exact envelope bytes that go on the wire.
type eventHead struct {
	ID             uuid.UUID `json:"id"`
	Type           string    `json:"type"`
	IdempotencyKey *string   `json:"idempotency_key"`
	OccurredAt     time.Time `json:"occurred_at"`
	CreatedAt      time.Time `json:"created_at"`
}

// marshalEvent renders head + "payload" (verbatim) + "attempts".
func marshalEvent(head eventHead, payload []byte, attempts []attemptResponse) ([]byte, error) {
	h, err := json.Marshal(head)
	if err != nil {
		return nil, err
	}
	a, err := json.Marshal(attempts)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(h)+len(payload)+len(a)+32)
	out = append(out, h[:len(h)-1]...) // drop the closing '}'
	out = append(out, `,"payload":`...)
	out = append(out, payload...)
	out = append(out, `,"attempts":`...)
	out = append(out, a...)
	out = append(out, '}', '\n')
	return out, nil
}

type attemptResponse struct {
	ID             uuid.UUID  `json:"id"`
	EndpointID     uuid.UUID  `json:"endpoint_id"`
	Status         string     `json:"status"`
	AttemptCount   int        `json:"attempt_count"`
	MaxAttempts    int        `json:"max_attempts"`
	NextAttemptAt  time.Time  `json:"next_attempt_at"`
	LastHTTPStatus *int       `json:"last_http_status"`
	LastError      *string    `json:"last_error"`
	DeliveredAt    *time.Time `json:"delivered_at"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

func utcPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

func (s *Server) getEvent(w http.ResponseWriter, r *http.Request) {
	p, _ := auth.PrincipalFrom(r.Context())
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		httpx.Error(w, http.StatusBadRequest, "invalid_request", "event id must be a UUID")
		return
	}
	ev, attempts, err := s.Store.GetEvent(r.Context(), p.TenantID, id)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	head := eventHead{
		ID: ev.ID, Type: ev.Type, IdempotencyKey: ev.IdempotencyKey,
		OccurredAt: ev.OccurredAt.UTC(), CreatedAt: ev.CreatedAt.UTC(),
	}
	out := make([]attemptResponse, 0, len(attempts))
	for _, a := range attempts {
		out = append(out, attemptResponse{
			ID: a.ID, EndpointID: a.EndpointID, Status: a.Status, AttemptCount: a.AttemptCount,
			MaxAttempts: a.MaxAttempts, NextAttemptAt: a.NextAttemptAt.UTC(), LastHTTPStatus: a.LastHTTPStatus,
			LastError: a.LastError, DeliveredAt: utcPtr(a.DeliveredAt), CreatedAt: a.CreatedAt.UTC(), UpdatedAt: a.UpdatedAt.UTC(),
		})
	}
	body, err := marshalEvent(head, ev.Payload, out)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(body); err != nil {
		s.log().DebugContext(r.Context(), "write response", "err", err)
	}
}
