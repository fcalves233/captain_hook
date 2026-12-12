package auth

import (
	"crypto/sha256"
	"strings"
	"testing"
)

func TestGenerateParseRoundTrip(t *testing.T) {
	for range 200 {
		full, prefix, hash, err := GenerateKey()
		if err != nil {
			t.Fatal(err)
		}
		if len(full) != 3+8+1+43 || !strings.HasPrefix(full, "ch_"+prefix+"_") {
			t.Fatalf("bad key %q", full)
		}
		p, s, err := ParseKey(full)
		if err != nil {
			t.Fatalf("ParseKey(%q): %v", full, err)
		}
		if p != prefix || len(p) != 8 || !only(p, hexLowercase) {
			t.Fatalf("prefix %q", p)
		}
		if len(s) != 43 || !only(s, alphabet62) {
			t.Fatalf("secret %q", s)
		}
		sum := sha256.Sum256([]byte(s))
		if string(sum[:]) != string(hash) {
			t.Fatal("hash is not sha256(secret)")
		}
	}
}

func TestParseKeyRejects(t *testing.T) {
	good := "ch_0123abcd_" + strings.Repeat("aZ9", 14) + "x"
	if _, _, err := ParseKey(good); err != nil {
		t.Fatalf("good key rejected: %v", err)
	}
	bad := []string{
		"",
		"ch_",
		strings.Replace(good, "ch_", "cx_", 1),
		strings.Replace(good, "ch_", "CH_", 1),
		"ch_0123ABCD_" + good[12:],  // uppercase hex
		"ch_0123abcg_" + good[12:],  // non-hex
		"ch_0123abcd-" + good[12:],  // wrong separator
		good[:len(good)-1],          // short secret
		good + "a",                  // long secret
		"ch_0123abc_" + good[11:],   // short prefix
		good[:20] + "-" + good[21:], // bad secret char
		good[:20] + "é" + good[22:], // non-ascii
		" " + good,
	}
	for _, k := range bad {
		if _, _, err := ParseKey(k); err == nil {
			t.Errorf("ParseKey(%q) accepted", k)
		}
	}
}

func TestHas(t *testing.T) {
	p := Principal{Scopes: []string{"events:write", "attempts:read"}}
	if !p.Has("events:write") || !p.Has("attempts:read") || p.Has("dashboard") || (Principal{}).Has("events:write") {
		t.Fatal("Has wrong")
	}
}

func TestValidScope(t *testing.T) {
	for _, s := range KnownScopes {
		if !ValidScope(s) {
			t.Errorf("%s invalid", s)
		}
	}
	if ValidScope("admin") || ValidScope("") {
		t.Error("unknown scope accepted")
	}
}
