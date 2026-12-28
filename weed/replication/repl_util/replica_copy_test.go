package repl_util

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/security"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

func TestCopyChunkFromReplicas(t *testing.T) {
	var goodReads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/missing":
			w.WriteHeader(http.StatusNotFound)
		case "/busy":
			w.WriteHeader(http.StatusTooManyRequests)
		case "/truncated":
			w.Header().Set("Content-Length", "4")
			io.WriteString(w, "AB")
		case "/short":
			io.WriteString(w, "AB")
		case "/good":
			goodReads.Add(1)
			io.WriteString(w, "ABCD")
		}
	}))
	defer srv.Close()
	view := &filer.ChunkView{ViewSize: 4, ChunkSize: 4, FileId: "1,aa"}
	for _, tc := range []struct {
		name      string
		paths     []string
		want      string
		wantErr   error
		goodReads int32
	}{
		{"retry before writing", []string{"/missing", "/good"}, "ABCD", nil, 1},
		{"all replicas missing", []string{"/missing", "/missing"}, "", util_http.ErrNotFound, 0},
		{"terminal read error", []string{"/busy"}, "", util_http.ErrTooManyRequests, 0},
		{"partial read error", []string{"/truncated", "/good"}, "AB", io.ErrUnexpectedEOF, 0},
		{"short successful response", []string{"/short", "/good"}, "AB", io.ErrUnexpectedEOF, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			goodReads.Store(0)
			var urls []string
			for _, p := range tc.paths {
				urls = append(urls, srv.URL+p)
			}
			var out bytes.Buffer
			err := copyChunkFromReplicas(view, urls, nil, func(p []byte) error { _, err := out.Write(p); return err })
			if !errors.Is(err, tc.wantErr) || out.String() != tc.want || goodReads.Load() != tc.goodReads {
				t.Fatalf("got %q, err %v, good replica reads %d", out.Bytes(), err, goodReads.Load())
			}
		})
	}
	wantErr := errors.New("destination write failed")
	var writes int
	err := copyChunkFromReplicas(view, []string{srv.URL + "/good", srv.URL + "/good"}, nil, func([]byte) error {
		writes++
		return wantErr
	})
	if !errors.Is(err, wantErr) || writes != 1 {
		t.Fatalf("write failure: got %v after %d writes", err, writes)
	}
}

func TestCopyChunkFromReplicasSendsSourceCredentialToFilerProxy(t *testing.T) {
	check := security.NewBasicAuth("admin", "secret")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !check.Allows(r) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		io.WriteString(w, "ABCD")
	}))
	defer srv.Close()
	view := &filer.ChunkView{ViewSize: 4, ChunkSize: 4, FileId: "1,aa"}
	basic := security.FilerBasicAuth("admin", "secret")
	provider := func(bool) security.EncodedJwt { return basic }
	var out bytes.Buffer
	err := copyChunkFromReplicas(view, []string{util_http.ProxyChunkUrl(srv.Listener.Addr().String(), view.FileId)}, provider, func(p []byte) error { _, err := out.Write(p); return err })
	if err != nil || out.String() != "ABCD" {
		t.Fatalf("got %q, err %v", out.Bytes(), err)
	}
}
