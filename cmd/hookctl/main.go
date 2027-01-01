// Command hookctl is the admin CLI: migrations, bootstrap of tenants, API keys
// and endpoints, and dead-letter replay. Results go to stdout as key=value lines; logs and errors
// go to stderr. Exit codes: 0 ok, 1 error, 2 usage.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/google/uuid"

	"github.com/fcalves233/captain_hook/internal/auth"
	"github.com/fcalves233/captain_hook/internal/config"
	"github.com/fcalves233/captain_hook/internal/endpoints"
	"github.com/fcalves233/captain_hook/internal/secrets"
	"github.com/fcalves233/captain_hook/internal/store"
	"github.com/fcalves233/captain_hook/migrations"
)

const (
	exitOK    = 0
	exitErr   = 1
	exitUsage = 2
)

const usage = `usage: hookctl <group> <action> [flags]

  migrate up | down | status
  tenant create   --name NAME
  apikey create   --tenant ID --name NAME [--scopes a,b]
  endpoint create --tenant ID --url URL [--types a,b] [--description D] [--rps 25] [--concurrency 8]
  endpoint enable --tenant ID --endpoint ID [--replay]
  endpoint replay --tenant ID --endpoint ID [--since RFC3339]
  attempt replay  --tenant ID --attempt ID
  seed            --receiver-url URL [--name demo]
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// errUsage marks errors that should exit 2.
type errUsage struct{ msg string }

func (e errUsage) Error() string { return e.msg }

type cli struct {
	cfg    config.Hookctl
	stdout io.Writer
	log    *slog.Logger
	st     *store.Store
}

func run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		_, _ = fmt.Fprint(stderr, usage)
		return exitUsage
	}
	cmd := args[0]
	rest := args[1:]
	if cmd != "seed" {
		if len(args) < 2 {
			_, _ = fmt.Fprint(stderr, usage)
			return exitUsage
		}
		cmd += " " + args[1]
		rest = args[2:]
	}

	cfg, err := config.LoadHookctl(getenv)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "hookctl:", err)
		return exitErr
	}
	c := &cli{
		cfg:    cfg,
		stdout: stdout,
		log:    slog.New(slog.NewJSONHandler(stderr, &slog.HandlerOptions{Level: cfg.LogLevel})),
	}

	var fn func(context.Context, []string, io.Writer) error
	switch cmd {
	case "migrate up", "migrate down", "migrate status":
		fn = c.migrate(strings.TrimPrefix(cmd, "migrate "))
	case "tenant create":
		fn = c.tenantCreate
	case "apikey create":
		fn = c.apikeyCreate
	case "endpoint create":
		fn = c.endpointCreate
	case "endpoint enable":
		fn = c.endpointEnable
	case "endpoint replay":
		fn = c.endpointReplay
	case "attempt replay":
		fn = c.attemptReplay
	case "seed":
		fn = c.seed
	default:
		_, _ = fmt.Fprintf(stderr, "hookctl: unknown command %q\n\n%s", cmd, usage)
		return exitUsage
	}

	err = fn(ctx, rest, stderr)
	if c.st != nil {
		c.st.Close()
	}
	var ue errUsage
	switch {
	case err == nil:
		return exitOK
	case errors.Is(err, flag.ErrHelp):
		return exitUsage
	case errors.As(err, &ue):
		_, _ = fmt.Fprintln(stderr, "hookctl:", err)
		return exitUsage
	default:
		_, _ = fmt.Fprintln(stderr, "hookctl:", err)
		return exitErr
	}
}

func (c *cli) open(ctx context.Context) error {
	st, err := store.Open(ctx, c.cfg.DatabaseURL)
	if err != nil {
		return err
	}
	c.st = st
	return nil
}

func (c *cli) keyring() (*secrets.Keyring, error) {
	if c.cfg.Keys == "" {
		return nil, errors.New("CAPTAINHOOK_KEYS is required for this command (master keys to encrypt endpoint secrets)")
	}
	return secrets.ParseKeyring(c.cfg.Keys, c.cfg.ActiveKey)
}

func (c *cli) out(kv ...string) error {
	for i := 0; i+1 < len(kv); i += 2 {
		if _, err := fmt.Fprintf(c.stdout, "%s=%s\n", kv[i], kv[i+1]); err != nil {
			return fmt.Errorf("write output: %w", err)
		}
	}
	return nil
}

func newFlags(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

func parse(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return errUsage{err.Error()}
	}
	if fs.NArg() > 0 {
		return errUsage{fmt.Sprintf("unexpected arguments: %s", strings.Join(fs.Args(), " "))}
	}
	return nil
}

func required(name, v string) error {
	if strings.TrimSpace(v) == "" {
		return errUsage{fmt.Sprintf("--%s is required", name)}
	}
	return nil
}

func splitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func parseID(flagName, s string) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.Nil, errUsage{fmt.Sprintf("--%s: invalid UUID %q", flagName, s)}
	}
	return id, nil
}

func parseTenant(s string) (uuid.UUID, error) { return parseID("tenant", s) }

func (c *cli) migrate(action string) func(context.Context, []string, io.Writer) error {
	return func(ctx context.Context, args []string, stderr io.Writer) error {
		if err := parse(newFlags("migrate "+action, stderr), args); err != nil {
			return err
		}
		switch action {
		case "up":
			return migrations.Up(ctx, c.cfg.DatabaseURL)
		case "down":
			return migrations.Down(ctx, c.cfg.DatabaseURL)
		default:
			return migrations.Status(ctx, c.cfg.DatabaseURL, c.stdout)
		}
	}
}

func (c *cli) tenantCreate(ctx context.Context, args []string, stderr io.Writer) error {
	fs := newFlags("tenant create", stderr)
	name := fs.String("name", "", "tenant name (required)")
	if err := parse(fs, args); err != nil {
		return err
	}
	if err := required("name", *name); err != nil {
		return err
	}
	if err := c.open(ctx); err != nil {
		return err
	}
	id, err := c.st.InsertTenant(ctx, *name)
	if err != nil {
		return err
	}
	c.log.Info("tenant created", "tenant_id", id)
	return c.out("tenant_id", id.String())
}

func (c *cli) apikeyCreate(ctx context.Context, args []string, stderr io.Writer) error {
	fs := newFlags("apikey create", stderr)
	tenant := fs.String("tenant", "", "tenant id (required)")
	name := fs.String("name", "", "key name (required)")
	scopes := fs.String("scopes", "", "comma-separated scopes (default: all except dashboard)")
	if err := parse(fs, args); err != nil {
		return err
	}
	if err := required("tenant", *tenant); err != nil {
		return err
	}
	if err := required("name", *name); err != nil {
		return err
	}
	tid, err := parseTenant(*tenant)
	if err != nil {
		return err
	}
	sc := splitList(*scopes)
	for _, s := range sc {
		if !auth.ValidScope(s) {
			return fmt.Errorf("unknown scope %q (known: %s)", s, strings.Join(auth.KnownScopes, ","))
		}
	}
	if err := c.open(ctx); err != nil {
		return err
	}
	id, full, err := auth.CreateKey(ctx, c.st, tid, *name, sc)
	if err != nil {
		return err
	}
	c.log.Info("api key created", "tenant_id", tid, "api_key_id", id)
	return c.out("api_key_id", id.String(), "api_key", full)
}

func (c *cli) endpointCreate(ctx context.Context, args []string, stderr io.Writer) error {
	fs := newFlags("endpoint create", stderr)
	tenant := fs.String("tenant", "", "tenant id (required)")
	u := fs.String("url", "", "endpoint URL (required)")
	types := fs.String("types", "", "comma-separated event types (default: all)")
	desc := fs.String("description", "", "description")
	rps := fs.Int("rps", 25, "rate limit, requests per second")
	conc := fs.Int("concurrency", 8, fmt.Sprintf("max concurrent deliveries (1-%d)", endpoints.MaxConcurrency))
	if err := parse(fs, args); err != nil {
		return err
	}
	if err := required("tenant", *tenant); err != nil {
		return err
	}
	if err := required("url", *u); err != nil {
		return err
	}
	tid, err := parseTenant(*tenant)
	if err != nil {
		return err
	}
	if *rps <= 0 || *conc <= 0 {
		return errUsage{"--rps and --concurrency must be > 0"}
	}
	p := endpoints.Params{TenantID: tid, URL: *u, Description: *desc, EventTypes: splitList(*types), RPS: *rps, Concurrency: *conc}
	if err := endpoints.ValidateURL(p.URL, c.cfg.AllowHTTP); err != nil {
		return err
	}
	if err := endpoints.ValidateEventTypes(p.EventTypes); err != nil {
		return err
	}
	kr, err := c.keyring()
	if err != nil {
		return err
	}
	if err := c.open(ctx); err != nil {
		return err
	}
	id, secret, err := endpoints.Create(ctx, c.st, kr, p, c.cfg.AllowHTTP)
	if err != nil {
		return err
	}
	c.log.Info("endpoint created", "tenant_id", tid, "endpoint_id", id)
	return c.out("endpoint_id", id.String(), "endpoint_secret", secret)
}

func (c *cli) seed(ctx context.Context, args []string, stderr io.Writer) error {
	fs := newFlags("seed", stderr)
	recv := fs.String("receiver-url", "", "receiver URL for the demo endpoint (required)")
	name := fs.String("name", "demo", "tenant name")
	if err := parse(fs, args); err != nil {
		return err
	}
	if err := required("receiver-url", *recv); err != nil {
		return err
	}
	if err := endpoints.ValidateURL(*recv, c.cfg.AllowHTTP); err != nil {
		return err
	}
	kr, err := c.keyring()
	if err != nil {
		return err
	}
	if err := c.open(ctx); err != nil {
		return err
	}
	tid, err := c.st.InsertTenant(ctx, *name)
	if err != nil {
		return err
	}
	keyID, key, err := auth.CreateKey(ctx, c.st, tid, *name, auth.KnownScopes)
	if err != nil {
		return err
	}
	epID, secret, err := endpoints.Create(ctx, c.st, kr, endpoints.Params{TenantID: tid, URL: *recv, Description: "demo receiver"}, c.cfg.AllowHTTP)
	if err != nil {
		return err
	}
	c.log.Info("seeded", "tenant_id", tid, "api_key_id", keyID, "endpoint_id", epID)
	return c.out(
		"tenant_id", tid.String(),
		"api_key_id", keyID.String(),
		"api_key", key,
		"endpoint_id", epID.String(),
		"endpoint_secret", secret,
		"curl", `curl -sS -i -X POST http://localhost:8080/v1/events -H "Authorization: Bearer `+key+
			`" -H "Idempotency-Key: demo-1" -d '{"type":"invoice.paid","data":{"amount":42}}'`,
	)
}
