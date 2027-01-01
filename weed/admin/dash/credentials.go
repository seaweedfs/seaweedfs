package dash

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"net/http"

	"github.com/gorilla/sessions"
)

const (
	sessionUsernameKey   = "username"
	sessionCredentialKey = "credential"
)

// Credentials are the users that the admin server is configured with. A user without a
// password cannot log in.
type Credentials struct {
	AdminUser, AdminPassword       string
	ReadOnlyUser, ReadOnlyPassword string
}

// lookup returns the password and the role of a user, or an empty password.
func (c Credentials) lookup(username string) (password, role string) {
	if username == c.AdminUser && c.AdminPassword != "" {
		return c.AdminPassword, "admin"
	}
	if username == c.ReadOnlyUser && c.ReadOnlyPassword != "" {
		return c.ReadOnlyPassword, RoleReadOnly
	}
	return "", ""
}

func (c Credentials) check(username, password string) bool {
	expected, _ := c.lookup(username)
	return expected != "" && subtle.ConstantTimeCompare([]byte(password), []byte(expected)) == 1
}

// startSession makes session one of the user, for as long as the user has this password.
func (c Credentials) startSession(session *sessions.Session, username string) error {
	csrfToken, err := generateCSRFToken()
	if err != nil {
		return err
	}
	clear(session.Values)
	password, _ := c.lookup(username)
	session.Values[sessionUsernameKey] = username
	session.Values[sessionCSRFTokenKey] = csrfToken
	session.Values[sessionCredentialKey] = sessionCredential(password, username, csrfToken)
	return nil
}

// SessionUser returns who the request is signed in as. The cookie outlives a restart, so the
// password and the role are those the server has now. A cookie that does not decode is no session.
func (c Credentials) SessionUser(store sessions.Store, r *http.Request) (username, role, csrfToken string, ok bool) {
	session, err := store.Get(r, sessionName)
	if err != nil {
		return "", "", "", false
	}
	username, _ = session.Values[sessionUsernameKey].(string)
	csrfToken, _ = session.Values[sessionCSRFTokenKey].(string)
	credential, _ := session.Values[sessionCredentialKey].([]byte)
	password, role := c.lookup(username)
	if password == "" || csrfToken == "" || !hmac.Equal(credential, sessionCredential(password, username, csrfToken)) {
		return "", "", "", false
	}
	return username, role, csrfToken, true
}

func sessionCredential(password, username, csrfToken string) []byte {
	// Hashed, as hmac.New panics on a short key under GODEBUG=fips140=only.
	key := sha256.Sum256([]byte(password))
	mac := hmac.New(sha256.New, key[:])
	mac.Write([]byte(csrfToken + "\x00" + username))
	return mac.Sum(nil)
}
