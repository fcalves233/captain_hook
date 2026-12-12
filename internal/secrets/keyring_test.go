package secrets

import (
	"bytes"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
)

func b64(b byte, n int) string { return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{b}, n)) }

var (
	k1 = "1:" + b64(1, 32)
	k2 = "2:" + b64(2, 32)
)

func mustRing(t *testing.T, keys string, active int) *Keyring {
	t.Helper()
	k, err := ParseKeyring(keys, active)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestRoundTrip(t *testing.T) {
	k := mustRing(t, k1, 1)
	aad := []byte("0123456789abcdef")
	ct, ver, err := k.Encrypt([]byte("whsec_abc"), aad)
	if err != nil || ver != 1 {
		t.Fatalf("encrypt: %v ver=%d", err, ver)
	}
	pt, err := k.Decrypt(ct, ver, aad)
	if err != nil || string(pt) != "whsec_abc" {
		t.Fatalf("decrypt: %q %v", pt, err)
	}
}

func TestDecryptFailures(t *testing.T) {
	k := mustRing(t, k1, 1)
	aad := []byte("aad-aad-aad-aad!")
	ct, ver, _ := k.Encrypt([]byte("secret"), aad)

	if _, err := k.Decrypt(ct, ver, []byte("other-aad-other!")); !errors.Is(err, ErrDecrypt) {
		t.Errorf("wrong AAD: %v", err)
	}
	if _, err := k.Decrypt(ct, 9, aad); !errors.Is(err, ErrDecrypt) {
		t.Errorf("unknown version: %v", err)
	}
	for i := range ct {
		bad := bytes.Clone(ct)
		bad[i] ^= 0x01
		if _, err := k.Decrypt(bad, ver, aad); !errors.Is(err, ErrDecrypt) {
			t.Fatalf("tampered byte %d accepted", i)
		}
	}
	if _, err := k.Decrypt(ct[:27], ver, aad); !errors.Is(err, ErrDecrypt) {
		t.Errorf("short ciphertext: %v", err)
	}
}

func TestNonceRandom(t *testing.T) {
	k := mustRing(t, k1, 1)
	a, _, _ := k.Encrypt([]byte("same"), nil)
	b, _, _ := k.Encrypt([]byte("same"), nil)
	if bytes.Equal(a, b) {
		t.Fatal("two encryptions are identical")
	}
}

func TestTwoVersions(t *testing.T) {
	old := mustRing(t, k1, 1)
	ct1, v1, _ := old.Encrypt([]byte("one"), nil)
	k := mustRing(t, " "+k1+" , "+k2+" ", 2)
	ct2, v2, _ := k.Encrypt([]byte("two"), nil)
	if v2 != 2 {
		t.Fatalf("active version = %d", v2)
	}
	if pt, err := k.Decrypt(ct1, v1, nil); err != nil || string(pt) != "one" {
		t.Errorf("v1: %q %v", pt, err)
	}
	if pt, err := k.Decrypt(ct2, v2, nil); err != nil || string(pt) != "two" {
		t.Errorf("v2: %q %v", pt, err)
	}
}

func TestParseErrors(t *testing.T) {
	secret := b64(7, 32)
	tests := []struct {
		name, keys string
		active     int
		want       string
	}{
		{"empty", "", 1, "no keys"},
		{"no colon", secret, 1, "want <version>:<base64>"},
		{"bad version", "x:" + secret, 1, "version must be"},
		{"zero version", "0:" + secret, 0, "version must be"},
		{"bad base64", "1:!!!", 1, "invalid base64"},
		{"unpadded", "1:" + strings.TrimRight(b64(1, 31), "="), 1, "invalid base64"},
		{"short key", "1:" + b64(1, 16), 1, "want 32 bytes"},
		{"long key", "1:" + b64(1, 33), 1, "want 32 bytes"},
		{"duplicate", "1:" + secret + ",1:" + secret, 1, "duplicate key version 1"},
		{"missing active", "1:" + secret, 2, "active key version 2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseKeyring(tt.keys, tt.active)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatal("error leaks key material")
			}
		})
	}
}
