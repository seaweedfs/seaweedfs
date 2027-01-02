package handlers

import (
	"net/http"

	"github.com/gorilla/sessions"
	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
	"github.com/seaweedfs/seaweedfs/weed/admin/view/layout"
	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// AuthHandlers contains authentication-related HTTP handlers
type AuthHandlers struct {
	adminServer  *dash.AdminServer
	sessionStore sessions.Store
}

// NewAuthHandlers creates a new instance of AuthHandlers
func NewAuthHandlers(adminServer *dash.AdminServer, store sessions.Store) *AuthHandlers {
	return &AuthHandlers{
		adminServer:  adminServer,
		sessionStore: store,
	}
}

// ShowLogin displays the login page
func (a *AuthHandlers) ShowLogin(credentials dash.Credentials) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if a.adminServer.PortalSessionOf(a.sessionStore, r) != nil {
			http.Redirect(w, r, dash.P(r.Context(), "/portal"), http.StatusSeeOther)
			return
		}
		if _, _, _, ok := credentials.SessionUser(a.sessionStore, r); ok {
			http.Redirect(w, r, dash.P(r.Context(), "/admin"), http.StatusSeeOther)
			return
		}
		session, err := a.sessionStore.Get(r, dash.SessionName())
		if err != nil {
			glog.V(1).Infof("Failed to load session for login page: %v", err)
		}

		var csrfToken string
		if session != nil {
			token, tokenErr := dash.EnsureSessionCSRFToken(session, r, w)
			if tokenErr != nil {
				glog.V(1).Infof("Failed to ensure CSRF token for login page: %v", tokenErr)
			} else {
				csrfToken = token
			}
		}

		errorMessage := r.URL.Query().Get("error")

		// Render login template
		w.Header().Set("Content-Type", "text/html")
		loginComponent := layout.LoginForm("SeaweedFS Admin", errorMessage, csrfToken)
		if err := loginComponent.Render(r.Context(), w); err != nil {
			writeJSONError(w, http.StatusInternalServerError, "Failed to render login template: "+err.Error())
			return
		}
	}
}

// HandleLogin handles login form submission
func (a *AuthHandlers) HandleLogin(credentials dash.Credentials) http.HandlerFunc {
	return a.adminServer.HandleLogin(a.sessionStore, credentials)
}

// HandleLogout handles user logout
func (a *AuthHandlers) HandleLogout(w http.ResponseWriter, r *http.Request) {
	a.adminServer.HandleLogout(a.sessionStore, w, r)
}
