package weed_server

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

// headerList splits a comma separated header value into lower case names.
func headerList(value string) []string {
	var names []string
	for _, name := range strings.Split(value, ",") {
		names = append(names, strings.ToLower(strings.TrimSpace(name)))
	}
	return names
}

func TestTusCorsPreflightNamesRequestedHeaders(t *testing.T) {
	const app = "https://app.example.com"
	fs, _ := newTusTestServer(t, nil)
	fs.option.AllowedOrigins = []string{app}
	for method, requested := range map[string]string{
		http.MethodPost:  "authorization,tus-resumable,upload-length,upload-metadata,upload-concat",
		http.MethodPatch: "authorization,content-type,tus-resumable,upload-offset,x-request-id",
		http.MethodHead:  "authorization,tus-resumable,x-http-method-override",
	} {
		url := "/.tus/.uploads/" + tusTestUploadID
		if method == http.MethodPost {
			url = "/.tus/buckets/data/x"
		}
		req := tusRequest(http.MethodOptions, url, map[string]string{
			"Origin":                         app,
			"Access-Control-Request-Method":  method,
			"Access-Control-Request-Headers": requested,
		}, "")
		rec := httptest.NewRecorder()
		fs.tusHandler(rec, req)
		if got := rec.Header().Get("Access-Control-Allow-Origin"); rec.Code != http.StatusOK || got != app {
			t.Fatalf("%s preflight: status %d, Allow-Origin %q", method, rec.Code, got)
		}
		if !slices.Contains(headerList(rec.Header().Get("Access-Control-Allow-Methods")), strings.ToLower(method)) {
			t.Errorf("%s preflight: method not allowed: %q", method, rec.Header().Get("Access-Control-Allow-Methods"))
		}
		allowed := headerList(rec.Header().Get("Access-Control-Allow-Headers"))
		for _, name := range headerList(requested) {
			if !slices.Contains(allowed, name) {
				t.Errorf("%s preflight: Allow-Headers does not name %s", method, name)
			}
		}
	}
}

func TestTusCorsOrigins(t *testing.T) {
	const app = "https://app.example.com"
	for _, tc := range []struct {
		name        string
		allowed     []string
		origin      string
		wantStatus  int
		wantAllowed string
	}{
		{"no origin", []string{app}, "", http.StatusOK, ""},
		{"any origin", []string{"*"}, app, http.StatusOK, "*"},
		{"listed origin", []string{app}, app, http.StatusOK, app},
		{"other origin", []string{app}, "https://evil.example.com", http.StatusForbidden, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, _ := newTusTestServer(t, nil)
			fs.option.AllowedOrigins = tc.allowed
			headers := map[string]string{"Authorization": "Bearer " + signFilerToken(t, tusTestWriteKey, nil, nil), "Upload-Length": "5"}
			if tc.origin != "" {
				headers["Origin"] = tc.origin
			}
			rec := httptest.NewRecorder()
			fs.tusHandler(rec, tusRequest(http.MethodOptions, "/.tus/buckets/data/x", headers, ""))
			if got := rec.Header().Get("Access-Control-Allow-Origin"); rec.Code != tc.wantStatus || got != tc.wantAllowed {
				t.Fatalf("status %d, Allow-Origin %q, want %d, %q", rec.Code, got, tc.wantStatus, tc.wantAllowed)
			}
			if tc.wantAllowed == "" {
				return
			}
			exposed := headerList(rec.Header().Get("Access-Control-Expose-Headers"))
			if !slices.Contains(exposed, "location") || !slices.Contains(exposed, "upload-offset") {
				t.Errorf("Expose-Headers %q", exposed)
			}
		})
	}
}
