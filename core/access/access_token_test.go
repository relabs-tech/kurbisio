package access

import "testing"

func TestAccessToken(t *testing.T) {
	for _, tc := range []struct {
		authorization, token string
		ok                   bool
	}{
		{"Bearer AAAA.secret", "AAAA.secret", true},
		{"bearer AAAA.secret", "AAAA.secret", true},
		{"AuthToken: AAAA.secret", "AAAA.secret", true},
		{"AuthToken: malformed", "malformed", true}, // the extension rejects it
		{"Bearer header.payload.signature", "", false},
		{"Bearer please", "", false},
		{"AAAA.secret", "", false},
		{"Bearer ", "", false},
		{"", "", false},
	} {
		if token, ok := AccessToken(tc.authorization); token != tc.token || ok != tc.ok {
			t.Errorf("AccessToken(%q) = %q, %v", tc.authorization, token, ok)
		}
	}
}
