package main

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// target parses the flags of a command that acts on one object of a tenant.
func target(tenant *string, name string, id *string) (tid, oid uuid.UUID, err error) {
	if err := required("tenant", *tenant); err != nil {
		return tid, oid, err
	}
	if err := required(name, *id); err != nil {
		return tid, oid, err
	}
	if tid, err = parseTenant(*tenant); err != nil {
		return tid, oid, err
	}
	oid, err = parseID(name, *id)
	return tid, oid, err
}

// notify wakes the workers. A failure only delays them until their next poll.
func (c *cli) notify(ctx context.Context) {
	if err := c.st.Notify(ctx, c.st.Pool); err != nil {
		c.log.Warn("could not wake the workers, they will find the work on their next poll", "err", err)
	}
}

func (c *cli) attemptReplay(ctx context.Context, args []string, stderr io.Writer) error {
	fs := newFlags("attempt replay", stderr)
	tenant := fs.String("tenant", "", "tenant id (required)")
	attempt := fs.String("attempt", "", "attempt id (required)")
	if err := parse(fs, args); err != nil {
		return err
	}
	tid, aid, err := target(tenant, "attempt", attempt)
	if err != nil {
		return err
	}
	if err := c.open(ctx); err != nil {
		return err
	}
	if err := c.st.ReplayAttempt(ctx, tid, aid); err != nil {
		return err
	}
	c.notify(ctx)
	c.log.Info("attempt replayed", "tenant_id", tid, "attempt_id", aid)
	return c.out("replayed", "1")
}

func (c *cli) endpointReplay(ctx context.Context, args []string, stderr io.Writer) error {
	fs := newFlags("endpoint replay", stderr)
	tenant := fs.String("tenant", "", "tenant id (required)")
	endpoint := fs.String("endpoint", "", "endpoint id (required)")
	sinceFlag := fs.String("since", "", "only attempts created at or after this RFC 3339 time")
	if err := parse(fs, args); err != nil {
		return err
	}
	tid, eid, err := target(tenant, "endpoint", endpoint)
	if err != nil {
		return err
	}
	var since *time.Time
	if *sinceFlag != "" {
		t, err := time.Parse(time.RFC3339, *sinceFlag)
		if err != nil {
			return errUsage{fmt.Sprintf("--since: invalid RFC 3339 time %q", *sinceFlag)}
		}
		since = &t
	}
	if err := c.open(ctx); err != nil {
		return err
	}
	n, err := c.st.ReplayEndpoint(ctx, tid, eid, since)
	if n > 0 || err == nil { // finished batches stay replayed, also on an error
		c.notify(ctx)
	}
	if err != nil {
		return fmt.Errorf("replayed %d before failing: %w", n, err)
	}
	c.log.Info("endpoint replayed", "tenant_id", tid, "endpoint_id", eid, "replayed", n)
	return c.out("replayed", strconv.FormatInt(n, 10))
}

func (c *cli) endpointEnable(ctx context.Context, args []string, stderr io.Writer) error {
	fs := newFlags("endpoint enable", stderr)
	tenant := fs.String("tenant", "", "tenant id (required)")
	endpoint := fs.String("endpoint", "", "endpoint id (required)")
	replay := fs.Bool("replay", false, "also replay the endpoint's dead letters")
	if err := parse(fs, args); err != nil {
		return err
	}
	tid, eid, err := target(tenant, "endpoint", endpoint)
	if err != nil {
		return err
	}
	if err := c.open(ctx); err != nil {
		return err
	}
	if err := c.st.EnableEndpoint(ctx, tid, eid); err != nil {
		return err
	}
	var n int64
	if *replay {
		n, err = c.st.ReplayEndpoint(ctx, tid, eid, nil)
	}
	c.notify(ctx) // the endpoint is enabled, so there may be work even if the replay failed
	if err != nil {
		return fmt.Errorf("endpoint enabled, replayed %d before failing: %w", n, err)
	}
	c.log.Info("endpoint enabled", "tenant_id", tid, "endpoint_id", eid, "replayed", n)
	return c.out("endpoint_id", eid.String(), "replayed", strconv.FormatInt(n, 10))
}
