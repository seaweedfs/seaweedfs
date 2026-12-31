package handlers

import (
	"container/list"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
	"github.com/seaweedfs/seaweedfs/weed/admin/view/app"
	"github.com/seaweedfs/seaweedfs/weed/admin/view/layout"
)

// maxFilerGroupViews bounds the views kept in memory. The one that was not used
// for the longest time goes first; it is built again when it is opened.
const maxFilerGroupViews = 32

// filerGroupViews serves the admin pages and API of each filer group under
// dash.FilerGroupPathPrefix, with the routes of the plain paths.
type filerGroupViews struct {
	adminServer *dash.AdminServer
	setup       func(view *dash.AdminServer, r *mux.Router)

	mu     sync.Mutex
	views  map[string]*list.Element
	recent *list.List // of *filerGroupView, the last used in front
}

type filerGroupView struct {
	filerGroup string
	handler    http.Handler
}

func newFilerGroupViews(adminServer *dash.AdminServer, setup func(*dash.AdminServer, *mux.Router)) *filerGroupViews {
	return &filerGroupViews{adminServer: adminServer, setup: setup, views: make(map[string]*list.Element), recent: list.New()}
}

func (v *filerGroupViews) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	escaped, _, hasPage := strings.Cut(strings.TrimPrefix(r.URL.EscapedPath(), dash.FilerGroupPathPrefix), "/")
	filerGroup, err := url.PathUnescape(escaped)
	if err != nil || filerGroup == "" {
		http.NotFound(w, r)
		return
	}
	if !v.adminServer.HasFilerGroup(filerGroup) {
		http.Error(w, fmt.Sprintf("filer group %q has no filer running", filerGroup), http.StatusNotFound)
		return
	}
	ctx := dash.WithFilerGroup(r.Context(), filerGroup)
	if !hasPage {
		http.Redirect(w, r, dash.P(ctx, "/admin"), http.StatusFound)
		return
	}
	// RawPath is empty if the path needs no special encoding, and StripPrefix
	// wants the prefix in both.
	prefix := dash.FilerGroupPathPrefix + filerGroup
	r = r.WithContext(ctx)
	stripped := *r.URL
	stripped.Path = strings.TrimPrefix(r.URL.Path, prefix)
	stripped.RawPath = ""
	if r.URL.RawPath != "" {
		stripped.RawPath = strings.TrimPrefix(r.URL.RawPath, dash.FilerGroupPathPrefix+escaped)
	}
	r.URL = &stripped
	v.handlerOf(filerGroup).ServeHTTP(w, r)
}

func (v *filerGroupViews) handlerOf(filerGroup string) http.Handler {
	v.mu.Lock()
	defer v.mu.Unlock()
	if element, found := v.views[filerGroup]; found {
		v.recent.MoveToFront(element)
		return element.Value.(*filerGroupView).handler
	}
	router := mux.NewRouter()
	v.setup(v.adminServer.ForFilerGroup(filerGroup), router)
	v.views[filerGroup] = v.recent.PushFront(&filerGroupView{filerGroup: filerGroup, handler: router})
	if v.recent.Len() > maxFilerGroupViews {
		oldest := v.recent.Remove(v.recent.Back()).(*filerGroupView)
		delete(v.views, oldest.filerGroup)
	}
	return router
}

// ShowFilerGroups renders the list of filer groups
func (h *ClusterHandlers) ShowFilerGroups(w http.ResponseWriter, r *http.Request) {
	username := usernameOrDefault(r)
	w.Header().Set("Content-Type", "text/html")
	viewCtx := layout.NewViewContext(r, username, dash.CSRFTokenFromContext(r.Context()))
	if err := layout.Layout(viewCtx, app.FilerGroups(h.adminServer.GetFilerGroups())).Render(r.Context(), w); err != nil {
		writeJSONError(w, http.StatusInternalServerError, "Failed to render template: "+err.Error())
	}
}

// GetFilerGroups returns the list of filer groups as JSON
func (h *ClusterHandlers) GetFilerGroups(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, h.adminServer.GetFilerGroups())
}

// chooseFilerGroup sends a page about buckets, files or topics to the list of
// filer groups if no filer is in the default group, whose page it is.
func (h *AdminHandlers) chooseFilerGroup(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, prefix := range []string{"/object-store/", "/files", "/mq/topics", "/notifications/"} {
			if strings.HasPrefix(r.URL.Path, prefix) && h.adminServer.OnlyNamedFilerGroups() {
				http.Redirect(w, r, dash.P(r.Context(), "/cluster/filer-groups"), http.StatusFound)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}
