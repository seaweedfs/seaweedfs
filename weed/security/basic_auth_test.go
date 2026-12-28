package security

import (
	"net/http/httptest"
	"testing"
)

func TestFilerBasicAuthPassesFilerCheck(t *testing.T) {
	check := NewBasicAuth("admin", "s3cr:et")
	for _, tc := range []struct {
		token EncodedJwt
		want  bool
	}{
		{FilerBasicAuth("admin", "s3cr:et"), true},
		{FilerBasicAuth("admin", "wrong"), false},
		{FilerBasicAuth("other", "s3cr:et"), false},
	} {
		r := httptest.NewRequest("GET", "/?proxyChunkId=3,01", nil)
		r.Header.Set("Authorization", AuthorizationValue(tc.token))
		if got := check.Allows(r); got != tc.want {
			t.Errorf("Allows(%q) = %v, want %v", tc.token, got, tc.want)
		}
	}
	if token := FilerBasicAuth("admin", ""); token != "" {
		t.Errorf("FilerBasicAuth without a password = %q, want empty", token)
	}
}

func TestAuthorizationValueKeepsBearerTokens(t *testing.T) {
	if got := AuthorizationValue("abc.def.ghi"); got != BearerPrefix+"abc.def.ghi" {
		t.Errorf("AuthorizationValue(jwt) = %q", got)
	}
}
