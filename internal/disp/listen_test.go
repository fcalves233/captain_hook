package disp

import (
	"testing"
	"time"
)

const listenerCount = `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND query = 'LISTEN captainhook_work'`

// With a one-minute poll tick, only LISTEN/NOTIFY can deliver in time.
func TestListenWakesPoller(t *testing.T) {
	e := newEnv(t)
	e.endpoint(statusServer(t, 200).URL)
	cfg := testConfig()
	cfg.PollInterval = time.Minute
	listening := func() bool { return e.int(listenerCount) == 1 }
	deliverOnNotify := func(total int) {
		t.Helper()
		time.Sleep(300 * time.Millisecond) // let the wake-up caused by the subscription pass
		e.event()
		if err := e.st.Notify(t.Context(), e.st.Pool); err != nil {
			t.Fatal(err)
		}
		e.waitDelivered(total, 2*time.Second)
	}

	e.startWorker(cfg)
	e.eventually(10*time.Second, "the listener", listening)
	deliverOnNotify(1)

	if n := e.int(`SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
		WHERE datname = current_database() AND query = 'LISTEN captainhook_work'`); n != 1 {
		t.Fatalf("terminated %d listeners", n)
	}
	e.eventually(5*time.Second, "the listener to go away", func() bool { return e.int(listenerCount) == 0 })
	e.eventually(10*time.Second, "the listener to reconnect", listening)
	deliverOnNotify(2)
}
