package dash

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/mux"
	"github.com/gorilla/sessions"
	"github.com/seaweedfs/seaweedfs/weed/glog"
)

const (
	portalSessionName     = "s3-portal-session"
	portalSessionIDKey    = "id"
	portalSessionLifetime = 24 * time.Hour

	maxPortalSessionsPerKey = 20
	maxPortalSessions       = 10000

	contextPortalSessionKey contextKey = "portal.session"
)

// PortalSession is a browser signed in with an S3 access key. The secret key
// stays in the memory of the admin server; the cookie only names the session.
type PortalSession struct {
	AccessKey string

	filerGroup string // whose users have the key
	secretKey  string
	expiresAt  time.Time
}

type portalSessions struct {
	mu   sync.Mutex
	byID map[string]*PortalSession
}

// add makes room by ending the oldest session, of the same key if that key
// already has its share.
func (p *portalSessions) add(session *PortalSession, now time.Time) (string, error) {
	id, err := generateCSRFToken()
	if err != nil {
		return "", err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.byID == nil {
		p.byID = make(map[string]*PortalSession)
	}
	var oldest, oldestOfKey string
	ofKey := 0
	for oldID, old := range p.byID {
		if !now.Before(old.expiresAt) {
			delete(p.byID, oldID)
			continue
		}
		if oldest == "" || old.expiresAt.Before(p.byID[oldest].expiresAt) {
			oldest = oldID
		}
		if old.AccessKey == session.AccessKey && old.filerGroup == session.filerGroup {
			ofKey++
			if oldestOfKey == "" || old.expiresAt.Before(p.byID[oldestOfKey].expiresAt) {
				oldestOfKey = oldID
			}
		}
	}
	if ofKey >= maxPortalSessionsPerKey {
		delete(p.byID, oldestOfKey)
	} else if len(p.byID) >= maxPortalSessions {
		delete(p.byID, oldest)
	}
	session.expiresAt = now.Add(portalSessionLifetime)
	p.byID[id] = session
	return id, nil
}

func (p *portalSessions) get(id string, now time.Time) *PortalSession {
	p.mu.Lock()
	defer p.mu.Unlock()
	session := p.byID[id]
	if session == nil || !now.Before(session.expiresAt) {
		return nil
	}
	return session
}

func (p *portalSessions) remove(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.byID, id)
}

// PortalSessionOf returns the portal session of the request's cookie, or nil.
func (s *AdminServer) PortalSessionOf(store sessions.Store, r *http.Request) *PortalSession {
	cookie, err := store.Get(r, portalSessionName)
	if err != nil {
		return nil
	}
	id, _ := cookie.Values[portalSessionIDKey].(string)
	session := s.signIns().portalSessions.get(id, time.Now())
	if session == nil || session.filerGroup != s.filerGroup {
		return nil
	}
	return session
}

func (s *AdminServer) startPortalSession(store sessions.Store, w http.ResponseWriter, r *http.Request, session *PortalSession) error {
	s.EndPortalSession(store, w, r)
	id, err := s.signIns().portalSessions.add(session, time.Now())
	if err != nil {
		return err
	}
	// A cookie that no longer decodes still yields a fresh session to save.
	cookie, _ := store.Get(r, portalSessionName)
	cookie.Values[portalSessionIDKey] = id
	cookie.Options.MaxAge = int(portalSessionLifetime / time.Second)
	if err := cookie.Save(r, w); err != nil {
		s.signIns().portalSessions.remove(id)
		return err
	}
	return nil
}

// EndPortalSession forgets the portal session of the request, if there is one.
func (s *AdminServer) EndPortalSession(store sessions.Store, w http.ResponseWriter, r *http.Request) {
	cookie, err := store.Get(r, portalSessionName)
	if err != nil || cookie.IsNew {
		return
	}
	if id, ok := cookie.Values[portalSessionIDKey].(string); ok {
		s.signIns().portalSessions.remove(id)
	}
	delete(cookie.Values, portalSessionIDKey)
	cookie.Options.MaxAge = -1
	if err := cookie.Save(r, w); err != nil {
		glog.Warningf("Failed to clear the portal session cookie: %v", err)
	}
}

// RequirePortalSession admits only browsers signed in with an S3 access key.
// An admin session does not count, and the admin routes never look at the
// portal cookie.
func (s *AdminServer) RequirePortalSession(store sessions.Store) mux.MiddlewareFunc {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			session := s.PortalSessionOf(store, r)
			if session == nil {
				redirectToLogin(w, r, "")
				return
			}
			ctx := context.WithValue(r.Context(), contextPortalSessionKey, session)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// PortalSessionFromContext returns the session RequirePortalSession admitted.
func PortalSessionFromContext(ctx context.Context) *PortalSession {
	session, _ := ctx.Value(contextPortalSessionKey).(*PortalSession)
	return session
}
