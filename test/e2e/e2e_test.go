// Package e2e is the automated M1 "done when": an event POSTed to the API
// reaches a receiver, signed, and its attempt shows as delivered.
package e2e

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fcalves233/captain_hook/internal/api"
	"github.com/fcalves233/captain_hook/internal/auth"
	"github.com/fcalves233/captain_hook/internal/config"
	"github.com/fcalves233/captain_hook/internal/disp"
	"github.com/fcalves233/captain_hook/internal/endpoints"
	"github.com/fcalves233/captain_hook/internal/ingest"
	"github.com/fcalves233/captain_hook/internal/notify"
	"github.com/fcalves233/captain_hook/internal/secrets"
	"github.com/fcalves233/captain_hook/internal/sign"
	"github.com/fcalves233/captain_hook/internal/store"
	"github.com/fcalves233/captain_hook/internal/store/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Run(m)) }

type received struct {
	header http.Header
	body   []byte
}

func TestEventReachesReceiverSigned(t *testing.T) {
	ctx := t.Context()
	st := &store.Store{Pool: pgtest.Pool(t)}
	quiet := slog.New(slog.NewJSONHandler(io.Discard, nil))

	// 1. Receiver that records every request.
	got := make(chan received, 8)
	recv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got <- received{r.Header.Clone(), b}
	}))
	defer recv.Close()

	// 2. Tenant, API key and endpoint, created the way hookctl does it.
	kr, err := secrets.ParseKeyring("1:"+base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{42}, 32)), 1)
	if err != nil {
		t.Fatal(err)
	}
	tenant, err := st.InsertTenant(ctx, "e2e")
	if err != nil {
		t.Fatal(err)
	}
	_, key, err := auth.CreateKey(ctx, st, tenant, "e2e", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, secret, err := endpoints.Create(ctx, st, kr, endpoints.Params{TenantID: tenant, URL: recv.URL + "/demo"}, true)
	if err != nil {
		t.Fatal(err)
	}
	signKey, err := sign.ParseSecret(secret)
	if err != nil {
		t.Fatal(err)
	}

	// 3. API, notifier and worker. The poll tick is too slow to help: the
	// delivery depends on LISTEN/NOTIFY.
	nt := notify.New(st, quiet)
	nctx, stopNotifier := context.WithCancel(context.Background())
	notifierDone := make(chan struct{})
	go func() { defer close(notifierDone); nt.Run(nctx) }()
	defer func() { stopNotifier(); <-notifierDone }()
	apiSrv := httptest.NewServer((&api.Server{
		Store: st, Auth: &auth.Authenticator{Store: st, Log: quiet}, Ingest: &ingest.Service{Store: st, Notify: nt.Signal}, Log: quiet,
	}).Handler())
	defer apiSrv.Close()
	cfg := config.Worker{
		BatchSize: 32, MaxInFlight: 256, PollInterval: time.Minute, LeaseTTL: 30 * time.Second,
		MaxQueueWait: 5 * time.Second, RequestTimeout: 10 * time.Second, RecordTimeout: 5 * time.Second, ShutdownGrace: 20 * time.Second,
		SweepInterval: 15 * time.Second, HeartbeatInterval: 10 * time.Second, BreakerThreshold: 10, AutoDisableAfter: 120 * time.Hour,
	}
	wctx, stopWorker := context.WithCancel(context.Background())
	defer stopWorker()
	workerDone := make(chan error, 1)
	go func() { workerDone <- disp.New(cfg, st, kr, disp.NewHTTPClient(nil), quiet).Run(wctx) }()

	// 4. POST the event.
	res := do(t, http.MethodPost, apiSrv.URL+"/v1/events", key, `{"type":"invoice.paid","data":{"amount":42}}`)
	var created struct {
		ID       uuid.UUID `json:"id"`
		Attempts int       `json:"attempts"`
	}
	if res.status != http.StatusAccepted || json.Unmarshal(res.body, &created) != nil || created.Attempts != 1 {
		t.Fatalf("POST /v1/events: %d %s", res.status, res.body)
	}

	// 5. Exactly one signed request reaches the receiver.
	var r received
	select {
	case r = <-got:
	case <-time.After(10 * time.Second):
		t.Fatal("receiver got nothing within 10s")
	}
	if r.header.Get("webhook-id") != created.ID.String() {
		t.Fatalf("webhook-id %q, want %s", r.header.Get("webhook-id"), created.ID)
	}
	ts, err := strconv.ParseInt(r.header.Get("webhook-timestamp"), 10, 64)
	if err != nil || time.Since(time.Unix(ts, 0)).Abs() > time.Minute {
		t.Fatalf("webhook-timestamp %q", r.header.Get("webhook-timestamp"))
	}
	if want := sign.Sign([][]byte{signKey}, created.ID.String(), ts, r.body); r.header.Get("webhook-signature") != want {
		t.Fatalf("signature %q does not verify", r.header.Get("webhook-signature"))
	}

	// 6. The event view shows the attempt delivered, and the body was the envelope.
	var ev struct {
		Payload  json.RawMessage `json:"payload"`
		Attempts []struct {
			Status         string `json:"status"`
			LastHTTPStatus *int   `json:"last_http_status"`
		} `json:"attempts"`
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		res := do(t, http.MethodGet, apiSrv.URL+"/v1/events/"+created.ID.String(), key, "")
		if res.status != http.StatusOK || json.Unmarshal(res.body, &ev) != nil || len(ev.Attempts) != 1 {
			t.Fatalf("GET event: %d %s", res.status, res.body)
		}
		if ev.Attempts[0].Status == "delivered" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("attempt still %s after 10s", ev.Attempts[0].Status)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if ev.Attempts[0].LastHTTPStatus == nil || *ev.Attempts[0].LastHTTPStatus != 200 {
		t.Fatalf("last_http_status %v", ev.Attempts[0].LastHTTPStatus)
	}
	if !bytes.Equal(r.body, ev.Payload) {
		t.Fatalf("receiver body %s != envelope %s", r.body, ev.Payload)
	}
	select {
	case extra := <-got:
		t.Fatalf("unexpected second delivery: %s", extra.body)
	default:
	}

	// 7. The worker stops promptly.
	stopWorker()
	select {
	case err := <-workerDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop within 5s")
	}
}

type response struct {
	status int
	body   []byte
}

func do(t *testing.T, method, url, key, body string) response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, bytes.NewReader([]byte(body)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response{res.StatusCode, b}
}
