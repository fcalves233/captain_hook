package endpoints

import (
	"errors"
	"strings"
	"testing"
)

func TestValidateURL(t *testing.T) {
	long := "https://example.com/" + strings.Repeat("a", 2048)
	tests := []struct {
		url       string
		allowHTTP bool
		ok        bool
	}{
		{"https://example.com/hook", false, true},
		{"https://example.com:8443/a?b=c", false, true},
		{"http://receiver:9000/demo", true, true},
		{"http://example.com/", false, false},
		{"ftp://example.com/", true, false},
		{"example.com/hook", true, false},
		{"https:///nohost", false, false},
		{"https://:443/", false, false},
		{"https://user:pw@example.com/", false, false},
		{"https://user@example.com/", false, false},
		{"https://example.com/#frag", false, false},
		{"https://example.com/#", false, false},
		{"https://exa mple.com/", false, false},
		{"", false, false},
		{long, false, false},
		{long[:2048], false, true},
	}
	for _, tt := range tests {
		err := ValidateURL(tt.url, tt.allowHTTP)
		if (err == nil) != tt.ok {
			t.Errorf("ValidateURL(%.60q, %v) = %v, want ok=%v", tt.url, tt.allowHTTP, err, tt.ok)
		}
		if err != nil && !errors.Is(err, ErrInvalid) {
			t.Errorf("error %v is not ErrInvalid", err)
		}
	}
}

func TestValidateEventTypes(t *testing.T) {
	if err := ValidateEventTypes([]string{"invoice.paid", "a-b_c.D9"}); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "a b", "a/b", strings.Repeat("x", 129)} {
		if err := ValidateEventTypes([]string{bad}); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
