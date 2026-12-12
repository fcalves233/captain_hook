// Package sign implements Standard Webhooks signing (SPEC §6.3).
package sign

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const secretPrefix = "whsec_"

// NewSecret returns "whsec_" + base64 of 32 random bytes.
func NewSecret() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("sign: random: %w", err)
	}
	return secretPrefix + base64.StdEncoding.EncodeToString(b), nil
}

// ParseSecret returns the HMAC key bytes of a "whsec_…" secret.
func ParseSecret(s string) ([]byte, error) {
	rest, ok := strings.CutPrefix(s, secretPrefix)
	if !ok {
		return nil, errors.New("sign: secret must start with whsec_")
	}
	key, err := base64.StdEncoding.DecodeString(rest)
	if err != nil {
		return nil, errors.New("sign: secret is not valid base64")
	}
	if len(key) == 0 {
		return nil, errors.New("sign: secret is empty")
	}
	return key, nil
}

// Sign returns the webhook-signature header value: one "v1,<sig>" entry per
// key, in the given order, separated by single spaces.
func Sign(keys [][]byte, msgID string, ts int64, body []byte) string {
	var sb strings.Builder
	tsStr := strconv.FormatInt(ts, 10)
	for i, key := range keys {
		mac := hmac.New(sha256.New, key)
		mac.Write([]byte(msgID))
		mac.Write([]byte("."))
		mac.Write([]byte(tsStr))
		mac.Write([]byte("."))
		mac.Write(body)
		if i > 0 {
			sb.WriteByte(' ')
		}
		sb.WriteString("v1,")
		sb.WriteString(base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	}
	return sb.String()
}
