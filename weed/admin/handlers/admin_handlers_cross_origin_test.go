package handlers

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
)

func TestAPIRefusesCrossOriginWrites(t *testing.T) {
	for _, authRequired := range []bool{false, true} {
		h := newRouteTestAdminHandlers()
		router := mux.NewRouter()
		h.SetupRoutes(router, authRequired, "admin", "password", "", "", true)

		var cookies []*http.Cookie
		if authRequired {
			req := httptest.NewRequest(http.MethodGet, "http://admin.example:23646/", nil)
			rec := httptest.NewRecorder()
			session, _ := h.sessionStore.Get(req, dash.SessionName())
			session.Values["authenticated"] = true
			session.Values["username"] = "admin"
			session.Values["role"] = "admin"
			if err := session.Save(req, rec); err != nil {
				t.Fatalf("save session: %v", err)
			}
			cookies = rec.Result().Cookies()
		}

		cases := []struct {
			name    string
			headers map[string]string
			refused bool
		}{
			{"same-site fetch", map[string]string{"Sec-Fetch-Site": "same-site", "Origin": "http://admin.example:8888"}, true},
			{"cross-site form", map[string]string{"Sec-Fetch-Site": "cross-site", "Origin": "https://evil.example"}, true},
			{"foreign origin", map[string]string{"Origin": "http://admin.example:8888"}, true},
			{"same-origin fetch", map[string]string{"Sec-Fetch-Site": "same-origin", "Origin": "http://admin.example:23646"}, false},
			{"same origin header", map[string]string{"Origin": "http://admin.example:23646"}, false},
			{"script client", nil, false},
		}
		for _, tc := range cases {
			req := httptest.NewRequest(http.MethodPost, "http://admin.example:23646/api/s3/buckets", strings.NewReader("{}"))
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			for _, c := range cookies {
				req.AddCookie(c)
			}
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			if refused := rec.Code == http.StatusForbidden; refused != tc.refused {
				t.Errorf("auth=%v %s: status %d, want refused=%v", authRequired, tc.name, rec.Code, tc.refused)
				continue
			}
			if tc.refused && (rec.Header().Get("Content-Type") != "application/json" || !strings.Contains(rec.Body.String(), `"error":"cross-origin request refused"`)) {
				t.Errorf("auth=%v %s: Content-Type %q body %q", authRequired, tc.name, rec.Header().Get("Content-Type"), rec.Body.String())
			}
		}
	}
}

func TestRequireSameOriginLetsReadsThrough(t *testing.T) {
	handler := dash.RequireSameOrigin()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest(http.MethodGet, "http://admin.example:23646/api/s3/buckets", nil)
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	req.Header.Set("Origin", "https://evil.example")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("cross-site GET: status %d, want %d", rec.Code, http.StatusNoContent)
	}
}
