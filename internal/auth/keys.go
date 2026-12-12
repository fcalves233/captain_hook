// Package auth implements tenant API keys, scopes and the HTTP auth middleware (SPEC §6.1).
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"

	"github.com/google/uuid"

	"github.com/fcalves233/captain_hook/internal/store"
)

const (
	keyPrefix    = "ch_"
	prefixLen    = 8
	secretLen    = 43
	createTries  = 3
	alphabet62   = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	hexLowercase = "0123456789abcdef"
)

// ErrMalformedKey is returned by ParseKey for anything that isn't a well-formed key.
var ErrMalformedKey = errors.New("auth: malformed API key")

// GenerateKey returns a new key "ch_<prefix>_<secret>", its prefix and the
// SHA-256 of the secret string.
func GenerateKey() (full, prefix string, hash []byte, err error) {
	pb := make([]byte, 4)
	if _, err := rand.Read(pb); err != nil {
		return "", "", nil, fmt.Errorf("auth: random: %w", err)
	}
	sb := make([]byte, 32)
	if _, err := rand.Read(sb); err != nil {
		return "", "", nil, fmt.Errorf("auth: random: %w", err)
	}
	prefix = hex.EncodeToString(pb)
	secret := new(big.Int).SetBytes(sb).Text(62)
	secret = strings.Repeat("0", secretLen-len(secret)) + secret
	sum := sha256.Sum256([]byte(secret))
	return keyPrefix + prefix + "_" + secret, prefix, sum[:], nil
}

// ParseKey splits a full key into its prefix and secret, validating the exact shape:
// "ch_" + 8 [0-9a-f] + "_" + 43 [0-9A-Za-z].
func ParseKey(full string) (prefix, secret string, err error) {
	if len(full) != len(keyPrefix)+prefixLen+1+secretLen || !strings.HasPrefix(full, keyPrefix) {
		return "", "", ErrMalformedKey
	}
	rest := full[len(keyPrefix):]
	prefix, secret = rest[:prefixLen], rest[prefixLen+1:]
	if rest[prefixLen] != '_' || !only(prefix, hexLowercase) || !only(secret, alphabet62) {
		return "", "", ErrMalformedKey
	}
	return prefix, secret, nil
}

func only(s, set string) bool {
	for i := 0; i < len(s); i++ {
		if strings.IndexByte(set, s[i]) < 0 {
			return false
		}
	}
	return true
}

// KnownScopes lists every scope a key can hold.
var KnownScopes = []string{"events:write", "endpoints:manage", "attempts:read", "attempts:replay", "dashboard"}

// ValidScope reports whether s is a known scope.
func ValidScope(s string) bool {
	for _, k := range KnownScopes {
		if k == s {
			return true
		}
	}
	return false
}

// Principal is the authenticated caller.
type Principal struct {
	TenantID, KeyID uuid.UUID
	Scopes          []string
}

// Has reports whether the principal holds scope.
func (p Principal) Has(scope string) bool {
	for _, s := range p.Scopes {
		if s == scope {
			return true
		}
	}
	return false
}

// CreateKey generates a key, inserts it (nil scopes = DB default), retries up
// to 3 times on a prefix collision, and returns the full key once.
func CreateKey(ctx context.Context, st *store.Store, tenantID uuid.UUID, name string, scopes []string) (id uuid.UUID, full string, err error) {
	for _, s := range scopes {
		if !ValidScope(s) {
			return uuid.Nil, "", fmt.Errorf("auth: unknown scope %q", s)
		}
	}
	for range createTries {
		full, prefix, hash, err := GenerateKey()
		if err != nil {
			return uuid.Nil, "", err
		}
		id, err = st.InsertAPIKey(ctx, tenantID, name, prefix, hash, scopes)
		if errors.Is(err, store.ErrPrefixTaken) {
			continue
		}
		if err != nil {
			return uuid.Nil, "", err
		}
		return id, full, nil
	}
	return uuid.Nil, "", fmt.Errorf("auth: %d prefix collisions in a row", createTries)
}
