package dash

import (
	"crypto/subtle"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/sessions"
	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// ShowLogin displays the login page.
func (s *AdminServer) ShowLogin(w http.ResponseWriter, r *http.Request) {
	http.Redirect(w, r, P(r.Context(), "/login"), http.StatusSeeOther)
}

// HandleLogin handles login form submission.
func (s *AdminServer) HandleLogin(store sessions.Store, adminUser, adminPassword, readOnlyUser, readOnlyPassword string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		prefix := URLPrefixFromContext(r.Context())
		if err := r.ParseForm(); err != nil {
			http.Redirect(w, r, prefix+"/login?error=Invalid form submission", http.StatusSeeOther)
			return
		}
		session, err := store.Get(r, sessionName)
		if err != nil {
			http.Redirect(w, r, prefix+"/login?error=Unable to create session. Please try again or contact administrator.", http.StatusSeeOther)
			return
		}

		if err := ValidateSessionCSRFToken(session, r); err != nil {
			http.Redirect(w, r, prefix+"/login?error=Invalid CSRF token", http.StatusSeeOther)
			return
		}

		loginUsername := r.FormValue("username")
		loginPassword := r.FormValue("password")

		attempt := loginAttemptKey(r, loginUsername)
		taken := s.loginLimiter.take(attempt, time.Now())
		if taken == nil {
			redirectToLogin(w, r, "Too many failed logins. Please try again in a minute.")
			return
		}

		var role string
		var authenticated bool

		// Check admin credentials.
		if adminPassword != "" && loginUsername == adminUser && subtle.ConstantTimeCompare([]byte(loginPassword), []byte(adminPassword)) == 1 {
			role = "admin"
			authenticated = true
		} else if readOnlyPassword != "" && loginUsername == readOnlyUser && subtle.ConstantTimeCompare([]byte(loginPassword), []byte(readOnlyPassword)) == 1 {
			// Check read-only credentials.
			role = RoleReadOnly
			authenticated = true
		}

		if authenticated {
			s.loginLimiter.reset(attempt)
			s.EndPortalSession(store, w, r)
			for key := range session.Values {
				delete(session.Values, key)
			}
			session.Values["authenticated"] = true
			session.Values["username"] = loginUsername
			session.Values["role"] = role
			csrfToken, err := generateCSRFToken()
			if err != nil {
				http.Redirect(w, r, prefix+"/login?error=Unable to create session. Please try again or contact administrator.", http.StatusSeeOther)
				return
			}
			session.Values[sessionCSRFTokenKey] = csrfToken
			if err := session.Save(r, w); err != nil {
				// Log the detailed error server-side for diagnostics.
				glog.Errorf("Failed to save session for user %s: %v", loginUsername, err)
				http.Redirect(w, r, prefix+"/login?error=Unable to create session. Please try again or contact administrator.", http.StatusSeeOther)
				return
			}

			http.Redirect(w, r, prefix+"/admin", http.StatusSeeOther)
			return
		}

		// A mistyped admin password must not reach the S3 gateway, not even as a signature.
		if strings.EqualFold(loginUsername, adminUser) || strings.EqualFold(loginUsername, readOnlyUser) {
			http.Redirect(w, r, prefix+"/login?error=Invalid credentials", http.StatusSeeOther)
			return
		}

		portalSession, err := s.signInWithS3Key(r, loginUsername, loginPassword)
		if err != nil {
			if !errors.Is(err, errS3LoginRefused) {
				s.loginLimiter.giveBack(taken)
			}
			redirectToLogin(w, r, portalLoginErrorMessage(err))
			return
		}
		s.loginLimiter.reset(attempt)
		endAdminSession(session, w, r)
		if err := s.startPortalSession(store, w, r, portalSession); err != nil {
			glog.Errorf("Failed to save portal session: %v", err)
			redirectToLogin(w, r, "Unable to create session. Please try again or contact administrator.")
			return
		}
		http.Redirect(w, r, prefix+"/portal", http.StatusSeeOther)
	}
}

// HandleLogout handles user logout.
func (s *AdminServer) HandleLogout(store sessions.Store, w http.ResponseWriter, r *http.Request) {
	prefix := URLPrefixFromContext(r.Context())
	s.EndPortalSession(store, w, r)
	session, err := store.Get(r, sessionName)
	if err != nil {
		http.Redirect(w, r, prefix+"/login", http.StatusSeeOther)
		return
	}
	endAdminSession(session, w, r)
	http.Redirect(w, r, prefix+"/login", http.StatusSeeOther)
}

func endAdminSession(session *sessions.Session, w http.ResponseWriter, r *http.Request) {
	for key := range session.Values {
		delete(session.Values, key)
	}
	session.Options.MaxAge = -1
	if err := session.Save(r, w); err != nil {
		glog.Warningf("Failed to save session during logout: %v", err)
	}
}

func redirectToLogin(w http.ResponseWriter, r *http.Request, message string) {
	target := P(r.Context(), "/login")
	if message != "" {
		target += "?error=" + url.QueryEscape(message)
	}
	http.Redirect(w, r, target, http.StatusSeeOther)
}
