package sign

import (
	"strings"
	"testing"
)

func TestStandardWebhooksVector(t *testing.T) {
	key, err := ParseSecret("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")
	if err != nil {
		t.Fatal(err)
	}
	got := Sign([][]byte{key}, "msg_p5jXN8AQM9LWM0D4loKWxJek", 1614265330, []byte(`{"test": 2432232314}`))
	const want = "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestTwoKeys(t *testing.T) {
	got := Sign([][]byte{[]byte("a"), []byte("b")}, "id", 1, []byte("x"))
	parts := strings.Split(got, " ")
	if len(parts) != 2 || !strings.HasPrefix(parts[0], "v1,") || !strings.HasPrefix(parts[1], "v1,") || parts[0] == parts[1] {
		t.Fatalf("got %q", got)
	}
	if parts[0] != Sign([][]byte{[]byte("a")}, "id", 1, []byte("x")) {
		t.Fatal("first entry is not the first key's signature")
	}
}

func TestParseSecretErrors(t *testing.T) {
	for _, s := range []string{"", "MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", "whsec_", "whsec_!!!", "WHSEC_abcd"} {
		if _, err := ParseSecret(s); err == nil {
			t.Errorf("ParseSecret(%q) accepted", s)
		}
	}
}

func TestNewSecret(t *testing.T) {
	s, err := NewSecret()
	if err != nil {
		t.Fatal(err)
	}
	key, err := ParseSecret(s)
	if err != nil || len(key) != 32 {
		t.Fatalf("key len %d, err %v", len(key), err)
	}
	s2, _ := NewSecret()
	if s == s2 {
		t.Fatal("secrets repeat")
	}
}
