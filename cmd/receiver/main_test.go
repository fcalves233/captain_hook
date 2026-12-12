package main

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
