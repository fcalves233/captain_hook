package config

import (
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func with(base map[string]string, kv ...string) map[string]string {
	out := make(map[string]string, len(base)+len(kv)/2)
	for k, v := range base {
		out[k] = v
	}
	for i := 0; i+1 < len(kv); i += 2 {
		out["CAPTAINHOOK_"+kv[i]] = kv[i+1]
	}
	return out
}

var workerBase = map[string]string{
	"CAPTAINHOOK_DATABASE_URL": "postgres://x",
	"CAPTAINHOOK_KEYS":         "1:AAAA",
}

func TestLoadWorkerDefaults(t *testing.T) {
	c, err := LoadWorker(env(workerBase))
	if err != nil {
		t.Fatal(err)
	}
	want := Worker{
		DatabaseURL: "postgres://x", LogLevel: slog.LevelInfo, Keys: "1:AAAA", ActiveKey: 1,
		BatchSize: 32, MaxInFlight: 256,
		PollInterval: time.Second, LeaseTTL: 30 * time.Second, MaxQueueWait: 5 * time.Second,
		RequestTimeout: 10 * time.Second, RecordTimeout: 5 * time.Second, ShutdownGrace: 20 * time.Second,
		SweepInterval: 15 * time.Second, HeartbeatInterval: 10 * time.Second,
		BreakerThreshold: 10, AutoDisableAfter: 120 * time.Hour,
	}
	if c != want {
		t.Fatalf("got %+v\nwant %+v", c, want)
	}
}

func TestLoadWorkerParses(t *testing.T) {
	c, err := LoadWorker(env(with(workerBase,
		"LOG_LEVEL", "debug", "BATCH_SIZE", "8", "MAX_IN_FLIGHT", "16", "POLL_INTERVAL", "50ms",
		"LEASE_TTL", "1m", "ACTIVE_KEY", "3", "KEYS", "1:a,3:b",
		"SWEEP_INTERVAL", "500ms", "HEARTBEAT_INTERVAL", "1s", "BREAKER_THRESHOLD", "3", "AUTO_DISABLE_AFTER", "2h")))
	if err != nil {
		t.Fatal(err)
	}
	if c.LogLevel != slog.LevelDebug || c.BatchSize != 8 || c.MaxInFlight != 16 ||
		c.PollInterval != 50*time.Millisecond || c.LeaseTTL != time.Minute || c.ActiveKey != 3 ||
		c.SweepInterval != 500*time.Millisecond || c.HeartbeatInterval != time.Second || c.BreakerThreshold != 3 || c.AutoDisableAfter != 2*time.Hour {
		t.Fatalf("unexpected %+v", c)
	}
}

func TestActiveKeyDefaultsToHighest(t *testing.T) {
	c, err := LoadWorker(env(with(workerBase, "KEYS", "2:a, 5:b ,3:c")))
	if err != nil {
		t.Fatal(err)
	}
	if c.ActiveKey != 5 {
		t.Fatalf("ActiveKey = %d, want 5", c.ActiveKey)
	}
}

func TestLoadWorkerErrors(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want string
	}{
		{"missing db", with(workerBase, "DATABASE_URL", ""), "CAPTAINHOOK_DATABASE_URL: required"},
		{"missing keys", with(workerBase, "KEYS", ""), "CAPTAINHOOK_KEYS: required"},
		{"bad duration", with(workerBase, "LEASE_TTL", "x"), `CAPTAINHOOK_LEASE_TTL: invalid duration "x"`},
		{"zero duration", with(workerBase, "POLL_INTERVAL", "0s"), "CAPTAINHOOK_POLL_INTERVAL: must be > 0"},
		{"negative duration", with(workerBase, "SHUTDOWN_GRACE", "-1s"), "CAPTAINHOOK_SHUTDOWN_GRACE: must be > 0"},
		{"bad int", with(workerBase, "BATCH_SIZE", "abc"), `CAPTAINHOOK_BATCH_SIZE: invalid integer "abc"`},
		{"zero int", with(workerBase, "MAX_IN_FLIGHT", "0"), "CAPTAINHOOK_MAX_IN_FLIGHT: must be > 0"},
		{"bad level", with(workerBase, "LOG_LEVEL", "loud"), `CAPTAINHOOK_LOG_LEVEL: invalid log level "loud"`},
		{"bad active key", with(workerBase, "ACTIVE_KEY", "one"), `CAPTAINHOOK_ACTIVE_KEY: invalid integer "one"`},
		{"invariant equality", with(workerBase, "LEASE_TTL", "20s"), "lease timing invariant violated"},
		{"invariant equality with both record phases", with(workerBase, "LEASE_TTL", "25s"), "lease timing invariant violated"},
		{"heartbeat too slow", with(workerBase, "HEARTBEAT_INTERVAL", "15s"), "CAPTAINHOOK_HEARTBEAT_INTERVAL: must be < 15s"},
		{"zero breaker threshold", with(workerBase, "BREAKER_THRESHOLD", "0"), "CAPTAINHOOK_BREAKER_THRESHOLD: must be > 0"},
		{"zero sweep interval", with(workerBase, "SWEEP_INTERVAL", "0s"), "CAPTAINHOOK_SWEEP_INTERVAL: must be > 0"},
		{"invariant violation", with(workerBase, "REQUEST_TIMEOUT", "25s"), "lease timing invariant violated"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := LoadWorker(env(tt.env))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want containing %q", err, tt.want)
			}
		})
	}
}

func TestInvariant(t *testing.T) {
	c := Worker{MaxQueueWait: 5 * time.Second, RequestTimeout: 10 * time.Second, RecordTimeout: 5 * time.Second}
	c.LeaseTTL = 30 * time.Second
	if err := c.Validate(); err != nil {
		t.Fatalf("defaults rejected: %v", err)
	}
	c.LeaseTTL = 25 * time.Second
	if err := c.Validate(); !errors.Is(err, ErrLeaseInvariant) {
		t.Fatalf("equality accepted: %v", err)
	}
	c.LeaseTTL = 26 * time.Second
	if err := c.Validate(); err != nil {
		t.Fatalf("26s rejected: %v", err)
	}
	c.LeaseTTL = 20 * time.Second
	if err := c.Validate(); !errors.Is(err, ErrLeaseInvariant) {
		t.Fatalf("20s accepted: %v", err)
	}
	c.LeaseTTL = 10 * time.Second
	if err := c.Validate(); !errors.Is(err, ErrLeaseInvariant) {
		t.Fatalf("violation accepted: %v", err)
	}
	// Claim + load runs under RecordTimeout before the queue wait: 10+1+10+10 = 31.
	c = Worker{MaxQueueWait: time.Second, RequestTimeout: 10 * time.Second, RecordTimeout: 10 * time.Second, LeaseTTL: 22 * time.Second}
	if err := c.Validate(); !errors.Is(err, ErrLeaseInvariant) {
		t.Fatalf("LoadJobs phase not counted: %v", err)
	}
	c.LeaseTTL = 31 * time.Second
	if err := c.Validate(); !errors.Is(err, ErrLeaseInvariant) {
		t.Fatalf("equality accepted: %v", err)
	}
	c.LeaseTTL = 32 * time.Second
	if err := c.Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
}

func TestLoadAPI(t *testing.T) {
	c, err := LoadAPI(env(map[string]string{"CAPTAINHOOK_DATABASE_URL": "pg"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.HTTPAddr != ":8080" || c.LogLevel != slog.LevelInfo || c.DatabaseURL != "pg" {
		t.Fatalf("unexpected %+v", c)
	}
	c, err = LoadAPI(env(map[string]string{"CAPTAINHOOK_DATABASE_URL": "pg", "CAPTAINHOOK_HTTP_ADDR": ":1", "CAPTAINHOOK_LOG_LEVEL": "warn"}))
	if err != nil || c.HTTPAddr != ":1" || c.LogLevel != slog.LevelWarn {
		t.Fatalf("unexpected %+v %v", c, err)
	}
	if _, err := LoadAPI(env(map[string]string{})); err == nil {
		t.Fatal("missing DATABASE_URL accepted")
	}
}

func TestLoadHookctl(t *testing.T) {
	c, err := LoadHookctl(env(map[string]string{"CAPTAINHOOK_DATABASE_URL": "pg"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.Keys != "" || c.ActiveKey != 0 || c.AllowHTTP {
		t.Fatalf("unexpected %+v", c)
	}
	c, err = LoadHookctl(env(map[string]string{"CAPTAINHOOK_DATABASE_URL": "pg", "CAPTAINHOOK_ALLOW_HTTP": "true", "CAPTAINHOOK_KEYS": "1:x"}))
	if err != nil || !c.AllowHTTP || c.ActiveKey != 1 {
		t.Fatalf("unexpected %+v %v", c, err)
	}
	if _, err := LoadHookctl(env(map[string]string{"CAPTAINHOOK_DATABASE_URL": "pg", "CAPTAINHOOK_ALLOW_HTTP": "maybe"})); err == nil ||
		!strings.Contains(err.Error(), `CAPTAINHOOK_ALLOW_HTTP: invalid bool "maybe"`) {
		t.Fatalf("err = %v", err)
	}
}

func TestLoadReceiver(t *testing.T) {
	c, err := LoadReceiver(env(map[string]string{}))
	if err != nil || c.Addr != ":9000" {
		t.Fatalf("unexpected %+v %v", c, err)
	}
	c, err = LoadReceiver(env(map[string]string{"CAPTAINHOOK_RECEIVER_ADDR": ":1"}))
	if err != nil || c.Addr != ":1" {
		t.Fatalf("unexpected %+v %v", c, err)
	}
}
