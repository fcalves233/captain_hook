package disp

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// Auto-disable loses nothing: enable with replay delivers the whole queue.
func TestAutoDisableEnableReplayDelivers(t *testing.T) {
	e := newEnv(t)
	var healthy atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !healthy.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()
	ep, _ := e.endpoint(srv.URL)
	e.events(5)
	e.exec("UPDATE endpoints SET consecutive_failures = 9, failing_since = NOW() - interval '6 days', max_concurrency = 1 WHERE id = $1", ep)
	cfg := testConfig()
	cfg.SweepInterval = 100 * time.Millisecond
	e.startWorker(cfg)
	e.eventually(10*time.Second, "auto-disable", func() bool {
		return e.int("SELECT count(*) FROM endpoints WHERE NOT is_active AND auto_disabled_at IS NOT NULL") == 1 && e.countStatus("dead_letter") == 5
	})

	healthy.Store(true)
	if err := e.st.EnableEndpoint(t.Context(), e.tenant, ep); err != nil {
		t.Fatal(err)
	}
	if n, err := e.st.ReplayEndpoint(t.Context(), e.tenant, ep, nil); err != nil || n != 5 {
		t.Fatalf("replayed %d, %v", n, err)
	}
	e.waitDelivered(5, 10*time.Second)
}
