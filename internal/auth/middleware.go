package auth

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/fcalves233/captain_hook/internal/httpx"
	"github.com/fcalves233/captain_hook/internal/store"
)

// ErrUnauthorized covers every authentication failure; callers can't tell them apart.
var ErrUnauthorized = errors.New("auth: unauthorized")

// dummyHash is compared against when the prefix is unknown, so a missing
// prefix costs the same as a wrong secret.
var dummyHash = sha256.Sum256([]byte("captainhook-dummy-secret-for-timing-equality"))

// Authenticator validates bearer keys against the store.
type Authenticator struct {
	Store *store.Store
	// Log receives last_used_at update failures; nil means slog.Default().
	Log *slog.Logger
	// touched, when set (tests only), is called after each async last_used_at update.
	touched func()
}

func (a *Authenticator) log() *slog.Logger {
	if a.Log != nil {
		return a.Log
	}
	return slog.Default()
}

// Authenticate resolves an Authorization header value to a Principal.
func (a *Authenticator) Authenticate(ctx context.Context, header string) (Principal, error) {
	// The scheme is case-insensitive (RFC 9110 §11.1); exactly one space follows it.
	scheme, full, ok := strings.Cut(header, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return Principal{}, ErrUnauthorized
	}
	prefix, secret, err := ParseKey(full)
	if err != nil {
		return Principal{}, ErrUnauthorized
	}
	key, err := a.Store.GetAPIKeyByPrefix(ctx, prefix)
	stored := dummyHash[:]
	switch {
	case err == nil:
		stored = key.KeyHash
	case errors.Is(err, store.ErrNotFound):
	default:
		return Principal{}, err
	}
	sum := sha256.Sum256([]byte(secret))
	match := subtle.ConstantTimeCompare(sum[:], stored) == 1
	if err != nil || !match || key.RevokedAt != nil {
		return Principal{}, ErrUnauthorized
	}
	go a.touch(ctx, key)
	return Principal{TenantID: key.TenantID, KeyID: key.ID, Scopes: key.Scopes}, nil
}

func (a *Authenticator) touch(ctx context.Context, key store.APIKey) {
	if a.touched != nil {
		defer a.touched()
	}
	tctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if _, err := a.Store.TouchAPIKey(tctx, key.ID); err != nil {
		a.log().Error("update api key last_used_at", "api_key_id", key.ID, "tenant_id", key.TenantID, "err", err)
	}
}

type principalKey struct{}

// PrincipalFrom returns the principal stored by Require.
func PrincipalFrom(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(Principal)
	return p, ok
}

// WithPrincipal returns ctx carrying p.
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// Require authenticates the request and checks scope before calling next.
func (a *Authenticator) Require(scope string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, err := a.Authenticate(r.Context(), r.Header.Get("Authorization"))
		if errors.Is(err, ErrUnauthorized) {
			httpx.Error(w, http.StatusUnauthorized, "unauthorized", "invalid API key")
			return
		}
		if err != nil {
			a.log().ErrorContext(r.Context(), "authenticate", "err", err)
			httpx.Error(w, http.StatusInternalServerError, "internal", "internal error")
			return
		}
		if !p.Has(scope) {
			httpx.Error(w, http.StatusForbidden, "forbidden", "API key lacks scope "+scope)
			return
		}
		next.ServeHTTP(w, r.WithContext(WithPrincipal(r.Context(), p)))
	})
}
