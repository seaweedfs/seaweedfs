package handlers

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/gorilla/sessions"
	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
)

// sessionTestServer is an admin server started with the credentials: adminUser,
// adminPassword, readOnlyUser, readOnlyPassword. The session keys are on its disk.
func sessionTestServer(store sessions.Store, credentials [4]string) http.Handler {
	h := newRouteTestAdminHandlers()
	h.sessionStore = store
	h.authHandlers = NewAuthHandlers(h.adminServer, store)
	router := mux.NewRouter()
	h.SetupRoutes(router, true, credentials[0], credentials[1], credentials[2], credentials[3], true)
	return router
}

func (b *portalBrowser) createBucketStatus() int {
	return b.do(httptest.NewRequest(http.MethodPost, "/api/s3/buckets", strings.NewReader("{}"))).Code
}

func TestSessionFollowsTheCredentials(t *testing.T) {
	const allowed, readOnly, signedOut = http.StatusBadRequest, http.StatusForbidden, http.StatusUnauthorized
	started := [4]string{"admin", "pw-a", "viewer", "pw-v"}
	for _, tc := range []struct {
		name      string
		user      string
		restarted [4]string
		want      int
	}{
		{"nothing changed, admin", "admin", started, allowed},
		{"nothing changed, viewer", "viewer", started, readOnly},
		{"admin password changed", "admin", [4]string{"admin", "pw-b", "viewer", "pw-v"}, signedOut},
		{"admin password changed, viewer", "viewer", [4]string{"admin", "pw-b", "viewer", "pw-v"}, readOnly},
		{"admin renamed", "admin", [4]string{"root", "pw-a", "viewer", "pw-v"}, signedOut},
		{"viewer password changed", "viewer", [4]string{"admin", "pw-a", "viewer", "pw-b"}, signedOut},
		{"viewer removed", "viewer", [4]string{"admin", "pw-a", "", ""}, signedOut},
		{"viewer without a password", "viewer", [4]string{"admin", "pw-a", "viewer", ""}, signedOut},
		{"admin is now a viewer", "admin", [4]string{"root", "pw-r", "admin", "pw-a"}, readOnly},
		{"viewer is now the admin", "viewer", [4]string{"viewer", "pw-v", "", ""}, allowed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := sessions.NewCookieStore([]byte("test-session-key"))
			b := &portalBrowser{t: t, handler: sessionTestServer(store, started), cookies: map[string]*http.Cookie{}}
			password := map[string]string{"admin": "pw-a", "viewer": "pw-v"}[tc.user]
			if got := b.login("", tc.user, password); got != "/admin" {
				t.Fatalf("login sends to %q", got)
			}

			b.handler = sessionTestServer(store, tc.restarted)
			if got := b.createBucketStatus(); got != tc.want {
				t.Errorf("status %d, want %d", got, tc.want)
			}
			loginPage := b.get("/login")
			if tc.want != signedOut {
				if got := loginPage.Header().Get("Location"); got != "/admin" {
					t.Errorf("the login page sends a signed-in user to %q", got)
				}
				return
			}
			if got := b.get("/admin").Header().Get("Location"); got != "/login" {
				t.Errorf("/admin sends to %q", got)
			}
			if loginPage.Code != http.StatusOK {
				t.Errorf("the login page answers %d", loginPage.Code)
			}
			if got := b.login("", tc.restarted[0], tc.restarted[1]); got != "/admin" {
				t.Errorf("a new login sends to %q", got)
			}
			if got := b.createBucketStatus(); got != allowed {
				t.Errorf("status %d after a new login", got)
			}
		})
	}
}

func TestSessionOfOtherKeysIsSignedOut(t *testing.T) {
	credentials := [4]string{"admin", "pw-a", "", ""}
	b := &portalBrowser{t: t, handler: sessionTestServer(sessions.NewCookieStore([]byte("old-session-key")), credentials), cookies: map[string]*http.Cookie{}}
	b.login("", "admin", "pw-a")

	b.handler = sessionTestServer(sessions.NewCookieStore([]byte("new-session-key")), credentials)
	if got := b.createBucketStatus(); got != http.StatusUnauthorized {
		t.Errorf("status %d, want %d", got, http.StatusUnauthorized)
	}
	if got := b.get("/admin").Header().Get("Location"); got != "/login" {
		t.Errorf("/admin sends to %q", got)
	}
	if got := b.login("", "admin", "pw-a"); got != "/admin" {
		t.Errorf("a new login sends to %q", got)
	}
}

// Sessions of earlier versions do not tell which password they began with.
func TestSessionWithoutCredentialIsSignedOut(t *testing.T) {
	store := sessions.NewCookieStore([]byte("test-session-key"))
	b := &portalBrowser{t: t, handler: sessionTestServer(store, [4]string{"admin", "pw-a", "", ""}), cookies: map[string]*http.Cookie{}}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	session, _ := store.Get(req, dash.SessionName())
	session.Values["authenticated"] = true
	session.Values["username"] = "admin"
	session.Values["role"] = "admin"
	session.Values["csrf_token"] = "token"
	if err := session.Save(req, rec); err != nil {
		t.Fatal(err)
	}
	b.cookies[dash.SessionName()] = rec.Result().Cookies()[0]
	if got := b.createBucketStatus(); got != http.StatusUnauthorized {
		t.Errorf("status %d, want %d", got, http.StatusUnauthorized)
	}
}
