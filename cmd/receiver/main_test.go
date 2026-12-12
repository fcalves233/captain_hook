package main

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
)

func post(t *testing.T, srv *httptest.Server, path, id string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+path, strings.NewReader(`{"type":"invoice.paid","data":{}}`))
	if err != nil {
		t.Fatal(err)
	}
	if id != "" {
		req.Header.Set("webhook-id", id)
	}
	res, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	return res.StatusCode
}

func getStats(t *testing.T, srv *httptest.Server) stats {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/stats", nil)
	res, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	var s stats
	if err := json.NewDecoder(res.Body).Decode(&s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestReceiverCountsDuplicates(t *testing.T) {
	srv := httptest.NewServer(newHandler(slog.New(slog.NewJSONHandler(io.Discard, nil))))
	defer srv.Close()
	if c := post(t, srv, "/demo", "msg_1"); c != 200 {
		t.Fatalf("status %d", c)
	}
	if c := post(t, srv, "/other/path", "msg_1"); c != 200 {
		t.Fatalf("status %d", c)
	}
	if s := getStats(t, srv); s != (stats{Total: 2, Unique: 1, Duplicates: 1}) {
		t.Fatalf("stats %+v", s)
	}
}

func TestReceiverMissingHeader(t *testing.T) {
	srv := httptest.NewServer(newHandler(slog.New(slog.NewJSONHandler(io.Discard, nil))))
	defer srv.Close()
	if c := post(t, srv, "/demo", ""); c != 400 {
		t.Fatalf("status %d", c)
	}
	if s := getStats(t, srv); s != (stats{}) {
		t.Fatalf("stats %+v", s)
	}
}

func TestReceiverBodyErrors(t *testing.T) {
	h := newHandler(slog.New(slog.NewJSONHandler(io.Discard, nil)))
	for name, tc := range map[string]struct {
		body io.Reader
		want int
	}{
		"too large":  {strings.NewReader(strings.Repeat("a", maxBody+1)), http.StatusRequestEntityTooLarge},
		"read error": {iotest.ErrReader(io.ErrUnexpectedEOF), http.StatusBadRequest},
	} {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/demo", tc.body)
			req.Header.Set("webhook-id", "msg_1")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status %d, want %d", rec.Code, tc.want)
			}
		})
	}
}
