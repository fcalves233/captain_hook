package ingest

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

var fixedNow = time.Date(2026, 12, 7, 10, 15, 0, 999_000_000, time.UTC)

func TestParseValid(t *testing.T) {
	tests := []struct {
		name, body, want string
		key              string
	}{
		{"no timestamp uses now, truncated",
			`{"type":"invoice.paid","data":{"amount":42}}`,
			`{"type":"invoice.paid","timestamp":"2026-12-07T10:15:00Z","data":{"amount":42}}`, ""},
		{"timestamp kept",
			`{"type":"a","timestamp":"2020-01-02T03:04:05Z","data":{}}`,
			`{"type":"a","timestamp":"2020-01-02T03:04:05Z","data":{}}`, ""},
		{"fractional seconds truncated",
			`{"type":"a","timestamp":"2020-01-02T03:04:05.987654Z","data":{}}`,
			`{"type":"a","timestamp":"2020-01-02T03:04:05Z","data":{}}`, ""},
		{"offset converted to UTC",
			`{"type":"a","timestamp":"2020-01-02T03:04:05+02:00","data":{}}`,
			`{"type":"a","timestamp":"2020-01-02T01:04:05Z","data":{}}`, ""},
		{"future accepted",
			`{"type":"a","timestamp":"2099-01-01T00:00:00Z","data":{}}`,
			`{"type":"a","timestamp":"2099-01-01T00:00:00Z","data":{}}`, ""},
		{"data bytes kept exactly",
			`{"data":{ "b":1,  "a":2 } , "type":"x.y-z_1"}`,
			`{"type":"x.y-z_1","timestamp":"2026-12-07T10:15:00Z","data":{ "b":1,  "a":2 }}`, ""},
		{"surrounding whitespace ok",
			" \n{\"type\":\"a\",\"data\":{}}\n ",
			`{"type":"a","timestamp":"2026-12-07T10:15:00Z","data":{}}`, ""},
		{"128-char type", `{"type":"` + strings.Repeat("t", 128) + `","data":{}}`,
			`{"type":"` + strings.Repeat("t", 128) + `","timestamp":"2026-12-07T10:15:00Z","data":{}}`, ""},
		{"255-byte key", `{"type":"a","data":{}}`,
			`{"type":"a","timestamp":"2026-12-07T10:15:00Z","data":{}}`, strings.Repeat("k", 255)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := parse([]byte(tt.body), tt.key, fixedNow)
			if err != nil {
				t.Fatal(err)
			}
			if string(p.Envelope) != tt.want {
				t.Fatalf("envelope\n got %s\nwant %s", p.Envelope, tt.want)
			}
			sum := sha256.Sum256([]byte(tt.body))
			if string(p.RequestHash) != string(sum[:]) {
				t.Fatal("request hash")
			}
			if !p.OccurredAt.Equal(p.OccurredAt.Truncate(time.Second)) || p.OccurredAt.Location() != time.UTC {
				t.Fatalf("occurred_at %v", p.OccurredAt)
			}
		})
	}
}

func TestParseInvalid(t *testing.T) {
	tests := []struct{ name, body, key string }{
		{"empty", ``, ""},
		{"malformed", `{"type":`, ""},
		{"not an object", `[]`, ""},
		{"unknown field", `{"type":"a","data":{},"timestmp":"x"}`, ""},
		{"trailing data", `{"type":"a","data":{}} {}`, ""},
		{"trailing garbage", `{"type":"a","data":{}}x`, ""},
		{"missing type", `{"data":{}}`, ""},
		{"null type", `{"type":null,"data":{}}`, ""},
		{"empty type", `{"type":"","data":{}}`, ""},
		{"129-char type", `{"type":"` + strings.Repeat("t", 129) + `","data":{}}`, ""},
		{"bad charset", `{"type":"a b","data":{}}`, ""},
		{"unicode type", `{"type":"é","data":{}}`, ""},
		{"numeric type", `{"type":1,"data":{}}`, ""},
		{"missing data", `{"type":"a"}`, ""},
		{"null data", `{"type":"a","data":null}`, ""},
		{"array data", `{"type":"a","data":[]}`, ""},
		{"scalar data", `{"type":"a","data":1}`, ""},
		{"string data", `{"type":"a","data":"x"}`, ""},
		{"bad timestamp", `{"type":"a","data":{},"timestamp":"yesterday"}`, ""},
		{"date-only timestamp", `{"type":"a","data":{},"timestamp":"2020-01-02"}`, ""},
		{"numeric timestamp", `{"type":"a","data":{},"timestamp":1}`, ""},
		{"256-byte key", `{"type":"a","data":{}}`, strings.Repeat("k", 256)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parse([]byte(tt.body), tt.key, fixedNow)
			var ve *ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("err = %v, want ValidationError", err)
			}
		})
	}
}

func TestParseTooLarge(t *testing.T) {
	overhead := len(`{"type":"a","timestamp":"2026-12-07T10:15:00Z","data":}`)
	mk := func(n int) []byte { // data object whose envelope is exactly n bytes
		pad := n - overhead - len(`{"p":""}`)
		return []byte(`{"type":"a","data":{"p":"` + strings.Repeat("x", pad) + `"}}`)
	}
	if p, err := parse(mk(MaxEnvelopeBytes), "", fixedNow); err != nil || len(p.Envelope) != MaxEnvelopeBytes {
		t.Fatalf("max size: %v len=%d", err, len(p.Envelope))
	}
	if _, err := parse(mk(MaxEnvelopeBytes+1), "", fixedNow); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("err = %v", err)
	}
}

// FuzzValidate runs its seeds in every `go test`. To fuzz, skip the container
// (fuzz workers re-run TestMain): CAPTAINHOOK_SKIP_INTEGRATION=1 go test -run ^$ -fuzz FuzzValidate ./internal/ingest
func FuzzValidate(f *testing.F) {
	for _, s := range []string{
		`{"type":"invoice.paid","data":{"amount":42}}`,
		`{"type":"a","timestamp":"2020-01-02T03:04:05.9+02:00","data":{ "b":1,  "a":2 }}`,
		`{"type":"a","data":{}} {}`,
		`{"type":"a","data":null}`,
		`{"type":"a\u0000","data":{"x":"\ud800"}}`,
		`{"type":"a","data":{"nested":{"deep":[1,2,{"x":null}]}}}`,
		``, `{`, `[]`, `null`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		p, err := parse(body, "", fixedNow)
		if err != nil {
			return
		}
		if !json.Valid(p.Envelope) {
			t.Fatalf("invalid envelope %q from %q", p.Envelope, body)
		}
		if len(p.Envelope) > MaxEnvelopeBytes {
			t.Fatal("oversize envelope accepted")
		}
	})
}
