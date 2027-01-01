// Package endpoints creates endpoints: URL check, secret generation,
// encryption at rest and insert. hookctl and the tests share it.
package endpoints

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"github.com/google/uuid"

	"github.com/fcalves233/captain_hook/internal/secrets"
	"github.com/fcalves233/captain_hook/internal/sign"
	"github.com/fcalves233/captain_hook/internal/store"
)

const (
	maxURLLen          = 2048
	defaultRPS         = 25
	defaultConcurrency = 8
)

// MaxConcurrency is the highest max_concurrency an endpoint may have: a quarter
// of a default worker's slots, so one slow endpoint can't block the queue (SPEC §5.2).
const MaxConcurrency = 64

// EventTypeRE is the event type rule shared with ingest.
var EventTypeRE = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,128}$`)

// ErrInvalid wraps every validation failure.
var ErrInvalid = errors.New("invalid endpoint")

// Params describes a new endpoint. RPS and Concurrency of 0 mean the defaults.
type Params struct {
	TenantID         uuid.UUID
	URL, Description string
	EventTypes       []string
	RPS, Concurrency int
}

// ValidateURL is the M1 URL shape check (SSRF policy comes in M3).
func ValidateURL(raw string, allowHTTP bool) error {
	if len(raw) > maxURLLen {
		return fmt.Errorf("%w: URL longer than %d characters", ErrInvalid, maxURLLen)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%w: URL does not parse", ErrInvalid)
	}
	switch {
	case u.Scheme == "https":
	case u.Scheme == "http" && allowHTTP:
	case u.Scheme == "http":
		return fmt.Errorf("%w: http URLs need CAPTAINHOOK_ALLOW_HTTP=true", ErrInvalid)
	default:
		return fmt.Errorf("%w: URL scheme must be https", ErrInvalid)
	}
	if u.Host == "" || u.Hostname() == "" {
		return fmt.Errorf("%w: URL has no host", ErrInvalid)
	}
	if u.User != nil {
		return fmt.Errorf("%w: URL must not contain userinfo", ErrInvalid)
	}
	if strings.Contains(raw, "#") {
		return fmt.Errorf("%w: URL must not contain a fragment", ErrInvalid)
	}
	return nil
}

// ValidateEventTypes checks each type against EventTypeRE.
func ValidateEventTypes(types []string) error {
	for _, t := range types {
		if !EventTypeRE.MatchString(t) {
			return fmt.Errorf("%w: event type %q must match %s", ErrInvalid, t, EventTypeRE)
		}
	}
	return nil
}

// Create validates p, generates and encrypts a signing secret, and inserts the
// endpoint. It returns the endpoint id and the plaintext secret (shown once).
func Create(ctx context.Context, st *store.Store, kr *secrets.Keyring, p Params, allowHTTP bool) (id uuid.UUID, secret string, err error) {
	if err := ValidateURL(p.URL, allowHTTP); err != nil {
		return uuid.Nil, "", err
	}
	if err := ValidateEventTypes(p.EventTypes); err != nil {
		return uuid.Nil, "", err
	}
	if p.RPS < 0 || p.Concurrency < 0 {
		return uuid.Nil, "", fmt.Errorf("%w: rps and concurrency must be positive", ErrInvalid)
	}
	if p.Concurrency > MaxConcurrency {
		return uuid.Nil, "", fmt.Errorf("%w: concurrency must be at most %d", ErrInvalid, MaxConcurrency)
	}
	if p.RPS == 0 {
		p.RPS = defaultRPS
	}
	if p.Concurrency == 0 {
		p.Concurrency = defaultConcurrency
	}
	id, err = uuid.NewV7()
	if err != nil {
		return uuid.Nil, "", fmt.Errorf("endpoint id: %w", err)
	}
	secret, err = sign.NewSecret()
	if err != nil {
		return uuid.Nil, "", err
	}
	ct, ver, err := kr.Encrypt([]byte(secret), id[:])
	if err != nil {
		return uuid.Nil, "", err
	}
	err = st.InsertEndpoint(ctx, store.NewEndpoint{
		ID: id, TenantID: p.TenantID, URL: p.URL, Description: p.Description, EventTypes: p.EventTypes,
		SecretEnc: ct, SecretKeyVersion: ver, RateLimitRPS: p.RPS, MaxConcurrency: p.Concurrency,
	})
	if err != nil {
		return uuid.Nil, "", err
	}
	return id, secret, nil
}
