package operation

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/security"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// retryCleanupServer answers every upload of the fid "1,0123456789" with fail
// and stores every other one, and records the deletes it gets.
type retryCleanupServer struct {
	fail http.HandlerFunc

	mu      sync.Mutex
	deletes []string // "<fid> <query without the fid> <authorization>"
}

func (s *retryCleanupServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	fid := strings.TrimPrefix(r.URL.Path, "/")
	if proxied := query.Get(util_http.ProxyChunkIdParam); proxied != "" {
		fid = proxied
		query.Del(util_http.ProxyChunkIdParam)
	}
	_, _ = io.Copy(io.Discard, r.Body)
	switch {
	case r.Method == http.MethodDelete:
		s.mu.Lock()
		s.deletes = append(s.deletes, strings.Join(strings.Fields(fid+" "+query.Encode()+" "+r.Header.Get("Authorization")), " "))
		s.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	case fid == "1,0123456789":
		s.fail(w, r)
	default:
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"size":3}`)
	}
}

// TestUploadWithRetryDeletesTheAbandonedChunk covers the needle a failed upload
// leaves on the primary when only a replica failed: the retry stores the data
// under another file id, so nothing would ever name or reclaim the first one.
func TestUploadWithRetryDeletesTheAbandonedChunk(t *testing.T) {
	const first, second = "1,0123456789", "2,0123456789"
	answer := func(status int, outcome string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if outcome != "" {
				w.Header().Set(util_http.WriteOutcomeHeader, outcome)
			}
			w.WriteHeader(status)
			_, _ = io.WriteString(w, `{"error":"failed to write to replicas"}`)
		}
	}
	for _, tc := range []struct {
		name  string
		fail  http.HandlerFunc
		proxy bool
		fsync bool
		want  []string
	}{
		{name: "replica failure", fail: answer(http.StatusInternalServerError, ""), want: []string{first + " Bearer token-" + first}},
		{name: "replica over its upload limit", fail: answer(http.StatusServiceUnavailable, ""), want: []string{first + " Bearer token-" + first}},
		{name: "no answer", fail: func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, want: []string{first + " Bearer token-" + first}},
		{name: "fsync is not passed on", fail: answer(http.StatusServiceUnavailable, ""), fsync: true, want: []string{first + " Bearer token-" + first}},
		// The filer authorizes a proxied delete; the volume token stays out of it.
		{name: "filer proxy", fail: answer(http.StatusServiceUnavailable, ""), proxy: true, want: []string{first}},
		// The last attempt was refused; an earlier one may have stored a copy.
		{name: "refused before append", fail: answer(http.StatusConflict, util_http.WriteOutcomeRefusedBeforeAppend), want: []string{first + " Bearer token-" + first}},
		{name: "expired token", fail: answer(http.StatusUnauthorized, util_http.WriteOutcomeExpiredJwtBeforeAppend)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := &retryCleanupServer{fail: tc.fail}
			server := httptest.NewServer(handler)
			defer server.Close()
			host := strings.TrimPrefix(server.URL, "http://")

			option := &UploadOption{MaxAttempts: 1}
			if tc.proxy {
				option.GenUploadUrl = GenUploadUrlProxy(host)
			}
			fids := []string{first, second}
			fid, _, err := newUploader(server.Client()).uploadWithRetryData(func() (string, string, security.EncodedJwt, bool, error) {
				next := fids[0]
				fids = fids[1:]
				return next, host, security.EncodedJwt("token-" + next), tc.fsync, nil
			}, option, []byte("abc"))
			if err != nil || fid != second {
				t.Fatalf("upload: fid %s, error %v", fid, err)
			}
			if !WaitForChunkCleanups(5 * time.Second) {
				t.Fatal("cleanup did not finish")
			}
			if !slices.Equal(handler.deletes, tc.want) {
				t.Fatalf("deletes = %q, want %q", handler.deletes, tc.want)
			}
		})
	}
}

// A failure that is not retried leaves no entry naming the file id either, so
// its chunk goes too, and the caller still gets the upload's error.
func TestUploadWithRetryDeletesTheChunkOfAFinalFailure(t *testing.T) {
	const url = "http://volume-a/1,0123456789"
	httpClient := &scriptedHTTPClient{responses: map[string][]scriptedHTTPResponse{
		url: {{status: http.StatusBadRequest, body: `{"error":"bad request"}`}},
	}}
	_, _, err := newUploader(httpClient).uploadWithRetryData(func() (string, string, security.EncodedJwt, bool, error) {
		return "1,0123456789", "volume-a", "", false, nil
	}, &UploadOption{MaxAttempts: 1}, []byte("abc"))
	if err == nil || !strings.Contains(err.Error(), "bad request") {
		t.Fatalf("error = %v, want the upload's own", err)
	}
	if !WaitForChunkCleanups(5 * time.Second) {
		t.Fatal("cleanup did not finish")
	}
	if !slices.Equal(httpClient.deletes, []string{url}) {
		t.Fatalf("deletes = %q, want %q", httpClient.deletes, url)
	}
}
