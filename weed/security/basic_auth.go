package security

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"net/http"
	"strings"
)

// BasicPrefix is the Authorization header scheme prefix for HTTP Basic
// credentials.
const BasicPrefix = "Basic "

// BasicAuth checks HTTP Basic credentials against one configured user and
// password. Values are compared as MACs under a random per-process key, so
// the check takes the same time whatever the lengths of the configured and
// supplied values, and no plain digest of the password is kept.
type BasicAuth struct {
	key      []byte
	user     []byte
	password []byte
}

// NewBasicAuth returns nil, meaning Basic Auth is off, when password is empty.
func NewBasicAuth(user, password string) *BasicAuth {
	if password == "" {
		return nil
	}
	a := &BasicAuth{key: make([]byte, sha256.Size)}
	rand.Read(a.key)
	a.user = a.mac(user)
	a.password = a.mac(password)
	return a
}

// Allows reports whether r carries the configured credentials.
func (a *BasicAuth) Allows(r *http.Request) bool {
	user, password, ok := r.BasicAuth()
	if !ok {
		return false
	}
	return subtle.ConstantTimeCompare(a.mac(user), a.user)&subtle.ConstantTimeCompare(a.mac(password), a.password) == 1
}

func (a *BasicAuth) mac(s string) []byte {
	h := hmac.New(sha256.New, a.key)
	h.Write([]byte(s))
	return h.Sum(nil)
}

// FilerBasicAuth encodes [filer.basic_auth] credentials as the Authorization
// value a client sends to the filer's HTTP API. It is empty when password is
// empty, the way NewBasicAuth turns the check off.
func FilerBasicAuth(user, password string) EncodedJwt {
	if password == "" {
		return ""
	}
	return EncodedJwt(BasicPrefix + base64.StdEncoding.EncodeToString([]byte(user+":"+password)))
}

// LoadFilerBasicAuthFromFile reads [filer.basic_auth] from a security file
// the way LoadFilerJwtFromFile reads jwt.filer_signing.
func LoadFilerBasicAuthFromFile(configFile string) (EncodedJwt, error) {
	v, err := readSecurityFile(configFile)
	if err != nil {
		return "", err
	}
	return FilerBasicAuth(v.GetString("filer.basic_auth.user"), v.GetString("filer.basic_auth.password")), nil
}

// AuthorizationValue is the Authorization header value for a credential:
// Basic credentials as they are, anything else as a bearer token.
func AuthorizationValue(token EncodedJwt) string {
	if strings.HasPrefix(string(token), BasicPrefix) {
		return string(token)
	}
	return BearerPrefix + string(token)
}
