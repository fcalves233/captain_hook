package ingest

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/fcalves233/captain_hook/internal/endpoints"
)

const (
	// MaxEnvelopeBytes is the largest envelope accepted (matches the events CHECK).
	MaxEnvelopeBytes = 262144
	// MaxIdempotencyKeyBytes is the longest Idempotency-Key accepted.
	MaxIdempotencyKeyBytes = 255
)

// ValidationError is a client error, reported as 400 invalid_request.
type ValidationError struct{ Msg string }

func (e *ValidationError) Error() string { return e.Msg }

func invalid(format string, args ...any) error {
	return &ValidationError{Msg: fmt.Sprintf(format, args...)}
}

// ErrPayloadTooLarge is returned when the envelope exceeds MaxEnvelopeBytes.
var ErrPayloadTooLarge = errors.New("envelope exceeds 262144 bytes")

// request is the producer's request body. Only these three fields are allowed.
type request struct {
	Type      *string         `json:"type"`
	Timestamp *string         `json:"timestamp"`
	Data      json.RawMessage `json:"data"`
}

// parsed is a validated request.
type parsed struct {
	Type        string
	OccurredAt  time.Time
	Envelope    []byte
	RequestHash []byte
}

// parse validates a request body and builds the Standard Webhooks envelope (SPEC §5.1).
func parse(body []byte, idempotencyKey string, now time.Time) (parsed, error) {
	if len(idempotencyKey) > MaxIdempotencyKeyBytes {
		return parsed{}, invalid("Idempotency-Key must be at most %d bytes", MaxIdempotencyKeyBytes)
	}

	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	var req request
	if err := dec.Decode(&req); err != nil {
		return parsed{}, invalid("invalid JSON body: %s", jsonErrMsg(err))
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return parsed{}, invalid("invalid JSON body: unexpected data after the JSON object")
	}

	if req.Type == nil {
		return parsed{}, invalid("type is required")
	}
	if !endpoints.EventTypeRE.MatchString(*req.Type) {
		return parsed{}, invalid("type must be 1-128 characters from [a-zA-Z0-9._-]")
	}

	data := bytes.TrimSpace(req.Data)
	if len(data) == 0 {
		return parsed{}, invalid("data is required")
	}
	if data[0] != '{' {
		return parsed{}, invalid("data must be a JSON object")
	}

	ts := now
	if req.Timestamp != nil {
		t, err := time.Parse(time.RFC3339Nano, *req.Timestamp)
		if err != nil {
			return parsed{}, invalid("timestamp must be an RFC 3339 time")
		}
		ts = t
	}
	ts = ts.UTC().Truncate(time.Second)

	typeJSON, err := json.Marshal(*req.Type)
	if err != nil {
		return parsed{}, fmt.Errorf("marshal type: %w", err)
	}
	var env bytes.Buffer
	env.Grow(len(data) + len(typeJSON) + 64)
	env.WriteString(`{"type":`)
	env.Write(typeJSON)
	env.WriteString(`,"timestamp":"`)
	env.WriteString(ts.Format(time.RFC3339))
	env.WriteString(`","data":`)
	env.Write(data)
	env.WriteString(`}`)
	if env.Len() > MaxEnvelopeBytes {
		return parsed{}, ErrPayloadTooLarge
	}

	sum := sha256.Sum256(body)
	return parsed{Type: *req.Type, OccurredAt: ts, Envelope: env.Bytes(), RequestHash: sum[:]}, nil
}

// jsonErrMsg turns decoder errors into short client-facing messages.
func jsonErrMsg(err error) string {
	var syn *json.SyntaxError
	var typ *json.UnmarshalTypeError
	switch {
	case errors.As(err, &syn):
		return fmt.Sprintf("syntax error at offset %d", syn.Offset)
	case errors.As(err, &typ):
		return fmt.Sprintf("field %s has the wrong type", typ.Field)
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "unexpected end of input"
	}
	return err.Error() // e.g. `json: unknown field "x"`
}
