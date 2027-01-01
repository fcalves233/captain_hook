package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"
)

const prefix = "CAPTAINHOOK_"

// API is the configuration of cmd/api.
type API struct {
	DatabaseURL, HTTPAddr string
	LogLevel              slog.Level
}

// Worker is the configuration of cmd/worker.
type Worker struct {
	DatabaseURL string
	LogLevel    slog.Level
	Keys        string
	ActiveKey   int

	BatchSize, MaxInFlight int

	PollInterval, LeaseTTL, MaxQueueWait, RequestTimeout, RecordTimeout, ShutdownGrace time.Duration

	SweepInterval, HeartbeatInterval time.Duration

	BreakerThreshold int
	AutoDisableAfter time.Duration
}

// Hookctl is the configuration of cmd/hookctl. Keys and ActiveKey are optional:
// only the commands that encrypt secrets need them.
type Hookctl struct {
	DatabaseURL string
	LogLevel    slog.Level
	Keys        string
	ActiveKey   int
	AllowHTTP   bool
}

// Receiver is the configuration of cmd/receiver.
type Receiver struct {
	Addr     string
	LogLevel slog.Level
}

// loader collects the first error while reading variables.
type loader struct {
	getenv func(string) string
	err    error
}

func (l *loader) fail(err error) {
	if l.err == nil {
		l.err = err
	}
}

func (l *loader) raw(name string) string {
	return strings.TrimSpace(l.getenv(prefix + name))
}

func (l *loader) str(name, def string) string {
	if v := l.raw(name); v != "" {
		return v
	}
	return def
}

func (l *loader) required(name string) string {
	v := l.raw(name)
	if v == "" {
		l.fail(fmt.Errorf("%s%s: required", prefix, name))
	}
	return v
}

func (l *loader) level(name string) slog.Level {
	v := l.raw(name)
	switch strings.ToLower(v) {
	case "", "info":
		return slog.LevelInfo
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	}
	l.fail(fmt.Errorf("%s%s: invalid log level %q (want debug, info, warn or error)", prefix, name, v))
	return slog.LevelInfo
}

func (l *loader) posInt(name string, def int) int {
	v := l.raw(name)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		l.fail(fmt.Errorf("%s%s: invalid integer %q", prefix, name, v))
		return def
	}
	if n <= 0 {
		l.fail(fmt.Errorf("%s%s: must be > 0, got %d", prefix, name, n))
	}
	return n
}

func (l *loader) optInt(name string) int {
	v := l.raw(name)
	if v == "" {
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		l.fail(fmt.Errorf("%s%s: invalid integer %q", prefix, name, v))
		return 0
	}
	return n
}

func (l *loader) boolean(name string, def bool) bool {
	v := l.raw(name)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		l.fail(fmt.Errorf("%s%s: invalid bool %q", prefix, name, v))
		return def
	}
	return b
}

func (l *loader) duration(name string, def time.Duration) time.Duration {
	v := l.raw(name)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		l.fail(fmt.Errorf("%s%s: invalid duration %q", prefix, name, v))
		return def
	}
	if d <= 0 {
		l.fail(fmt.Errorf("%s%s: must be > 0, got %s", prefix, name, d))
	}
	return d
}

// activeKey returns ACTIVE_KEY, defaulting to the highest version listed in
// keys (0 if none can be read). Full validation happens in secrets.ParseKeyring.
func (l *loader) activeKey(keys string) int {
	if l.raw("ACTIVE_KEY") != "" {
		return l.optInt("ACTIVE_KEY")
	}
	best := 0
	for _, part := range strings.Split(keys, ",") {
		ver, _, ok := strings.Cut(part, ":")
		if !ok {
			continue
		}
		if n, err := strconv.Atoi(strings.TrimSpace(ver)); err == nil && n > best {
			best = n
		}
	}
	return best
}

// LoadAPI loads the API configuration.
func LoadAPI(getenv func(string) string) (API, error) {
	l := &loader{getenv: getenv}
	c := API{
		DatabaseURL: l.required("DATABASE_URL"),
		LogLevel:    l.level("LOG_LEVEL"),
		HTTPAddr:    l.str("HTTP_ADDR", ":8080"),
	}
	return c, l.err
}

// LoadWorker loads the worker configuration and enforces the lease timing
// invariant (SPEC §5.4) and the heartbeat limit.
func LoadWorker(getenv func(string) string) (Worker, error) {
	l := &loader{getenv: getenv}
	c := Worker{
		DatabaseURL:    l.required("DATABASE_URL"),
		LogLevel:       l.level("LOG_LEVEL"),
		Keys:           l.required("KEYS"),
		BatchSize:      l.posInt("BATCH_SIZE", 32),
		MaxInFlight:    l.posInt("MAX_IN_FLIGHT", 256),
		PollInterval:   l.duration("POLL_INTERVAL", time.Second),
		LeaseTTL:       l.duration("LEASE_TTL", 30*time.Second),
		MaxQueueWait:   l.duration("MAX_QUEUE_WAIT", 5*time.Second),
		RequestTimeout: l.duration("REQUEST_TIMEOUT", 10*time.Second),
		RecordTimeout:  l.duration("RECORD_TIMEOUT", 5*time.Second),
		ShutdownGrace:  l.duration("SHUTDOWN_GRACE", 20*time.Second),

		SweepInterval:     l.duration("SWEEP_INTERVAL", 15*time.Second),
		HeartbeatInterval: l.duration("HEARTBEAT_INTERVAL", 10*time.Second),
		BreakerThreshold:  l.posInt("BREAKER_THRESHOLD", 10),
		AutoDisableAfter:  l.duration("AUTO_DISABLE_AFTER", 120*time.Hour),
	}
	c.ActiveKey = l.activeKey(c.Keys)
	if l.err != nil {
		return c, l.err
	}
	if err := c.Validate(); err != nil {
		return c, err
	}
	return c, nil
}

// ErrLeaseInvariant is returned when the lease timing invariant does not hold.
var ErrLeaseInvariant = errors.New("lease timing invariant violated")

// maxHeartbeat keeps two heartbeats inside the 30s live window, so one missed
// beat can't drop a worker from the registry (SPEC §5.10).
const maxHeartbeat = 15 * time.Second

// Validate checks the lease timing invariant (SPEC §5.4) and the heartbeat
// limit. Claim + load share one RecordTimeout deadline and run before the queue
// wait, so that phase is added to the others.
func (c Worker) Validate() error {
	sum := c.RecordTimeout + c.MaxQueueWait + c.RequestTimeout + c.RecordTimeout
	if sum >= c.LeaseTTL {
		return fmt.Errorf("%w: %sRECORD_TIMEOUT (%s) + %sMAX_QUEUE_WAIT (%s) + %sREQUEST_TIMEOUT (%s) + %sRECORD_TIMEOUT (%s) = %s must be < %sLEASE_TTL (%s)",
			ErrLeaseInvariant, prefix, c.RecordTimeout, prefix, c.MaxQueueWait, prefix, c.RequestTimeout, prefix, c.RecordTimeout, sum, prefix, c.LeaseTTL)
	}
	if c.HeartbeatInterval >= maxHeartbeat {
		return fmt.Errorf("%sHEARTBEAT_INTERVAL: must be < %s, got %s", prefix, maxHeartbeat, c.HeartbeatInterval)
	}
	return nil
}

// LoadHookctl loads the hookctl configuration.
func LoadHookctl(getenv func(string) string) (Hookctl, error) {
	l := &loader{getenv: getenv}
	c := Hookctl{
		DatabaseURL: l.required("DATABASE_URL"),
		LogLevel:    l.level("LOG_LEVEL"),
		Keys:        l.raw("KEYS"),
		AllowHTTP:   l.boolean("ALLOW_HTTP", false),
	}
	c.ActiveKey = l.activeKey(c.Keys)
	return c, l.err
}

// LoadReceiver loads the demo receiver configuration.
func LoadReceiver(getenv func(string) string) (Receiver, error) {
	l := &loader{getenv: getenv}
	c := Receiver{
		Addr:     l.str("RECEIVER_ADDR", ":9000"),
		LogLevel: l.level("LOG_LEVEL"),
	}
	return c, l.err
}
