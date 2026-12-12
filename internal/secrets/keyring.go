// Package secrets encrypts signing secrets at rest with AES-256-GCM under
// versioned master keys (SPEC §6.3).
package secrets

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const (
	keySize   = 32
	nonceSize = 12
	tagSize   = 16
)

// ErrDecrypt is returned when a ciphertext can't be decrypted.
var ErrDecrypt = errors.New("secrets: decryption failed")

// Keyring maps key versions to AEADs and knows the active version.
type Keyring struct {
	aeads  map[int]cipher.AEAD
	active int
}

// ParseKeyring parses "<version>:<base64>,…" (standard base64 with padding,
// each key exactly 32 bytes). active must be one of the versions.
func ParseKeyring(keys string, active int) (*Keyring, error) {
	k := &Keyring{aeads: map[int]cipher.AEAD{}, active: active}
	if strings.TrimSpace(keys) == "" {
		return nil, errors.New("secrets: no keys configured")
	}
	for i, part := range strings.Split(keys, ",") {
		part = strings.TrimSpace(part)
		verStr, b64, ok := strings.Cut(part, ":")
		if !ok {
			return nil, fmt.Errorf("secrets: key entry %d: want <version>:<base64>", i+1)
		}
		ver, err := strconv.Atoi(strings.TrimSpace(verStr))
		if err != nil || ver < 1 {
			return nil, fmt.Errorf("secrets: key entry %d: version must be an integer >= 1", i+1)
		}
		if _, dup := k.aeads[ver]; dup {
			return nil, fmt.Errorf("secrets: duplicate key version %d", ver)
		}
		raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64))
		if err != nil {
			return nil, fmt.Errorf("secrets: key version %d: invalid base64", ver)
		}
		if len(raw) != keySize {
			return nil, fmt.Errorf("secrets: key version %d: want %d bytes, got %d", ver, keySize, len(raw))
		}
		block, err := aes.NewCipher(raw)
		if err != nil {
			return nil, fmt.Errorf("secrets: key version %d: %w", ver, err)
		}
		gcm, err := cipher.NewGCM(block)
		if err != nil {
			return nil, fmt.Errorf("secrets: key version %d: %w", ver, err)
		}
		k.aeads[ver] = gcm
	}
	if _, ok := k.aeads[active]; !ok {
		return nil, fmt.Errorf("secrets: active key version %d is not configured", active)
	}
	return k, nil
}

// Active returns the version new ciphertexts are encrypted under.
func (k *Keyring) Active() int { return k.active }

// Encrypt seals plaintext under the active key: nonce(12) || ciphertext+tag.
func (k *Keyring) Encrypt(plaintext, aad []byte) (ciphertext []byte, version int, err error) {
	nonce := make([]byte, nonceSize, nonceSize+len(plaintext)+tagSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, 0, fmt.Errorf("secrets: nonce: %w", err)
	}
	return k.aeads[k.active].Seal(nonce, nonce, plaintext, aad), k.active, nil
}

// Decrypt opens a ciphertext produced by Encrypt with the given key version.
func (k *Keyring) Decrypt(ciphertext []byte, version int, aad []byte) ([]byte, error) {
	aead, ok := k.aeads[version]
	if !ok {
		return nil, fmt.Errorf("%w: unknown key version %d", ErrDecrypt, version)
	}
	if len(ciphertext) < nonceSize+tagSize {
		return nil, fmt.Errorf("%w: ciphertext too short", ErrDecrypt)
	}
	pt, err := aead.Open(nil, ciphertext[:nonceSize], ciphertext[nonceSize:], aad)
	if err != nil {
		return nil, fmt.Errorf("%w: authentication failed", ErrDecrypt)
	}
	return pt, nil
}
