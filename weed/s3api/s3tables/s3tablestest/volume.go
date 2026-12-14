package s3tablestest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// Volume is an in-memory volume server: it stores chunk uploads by file ID,
// serves them back, and records each upload's request.
type Volume struct {
	mu      sync.Mutex
	server  *httptest.Server
	chunks  map[string][]byte
	gzipped map[string]bool
	uploads []Upload
	assigns []*filer_pb.AssignVolumeRequest
	nextKey int
}

// Upload is one chunk write a Volume received.
type Upload struct {
	FileID string
	Fsync  bool
}

// ServeVolumes starts a Volume and makes the filer assign every write to it.
func (f *MemFiler) ServeVolumes(t testing.TB) *Volume {
	t.Helper()
	util_http.InitGlobalHttpClient()
	v := &Volume{chunks: make(map[string][]byte), gzipped: make(map[string]bool)}
	v.server = httptest.NewServer(http.HandlerFunc(v.serve))
	t.Cleanup(v.server.Close)
	u, err := url.Parse(v.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.VolumeURL = u.Host
	f.mu.Unlock()
	f.OnAssignVolume(func(req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
		v.mu.Lock()
		defer v.mu.Unlock()
		v.assigns = append(v.assigns, req)
		v.nextKey++
		return &filer_pb.AssignVolumeResponse{
			FileId:   fmt.Sprintf("7,%x%08x", v.nextKey, 0x1234abcd),
			Count:    req.Count,
			Location: &filer_pb.Location{Url: u.Host, PublicUrl: u.Host},
		}, nil
	})
	return v
}

func (v *Volume) serve(w http.ResponseWriter, r *http.Request) {
	fid := strings.TrimPrefix(r.URL.Path, "/")
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		v.mu.Lock()
		data, ok := v.chunks[fid]
		gzipped := v.gzipped[fid]
		v.mu.Unlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		if gzipped {
			// Stored as the uploader compressed it, as a volume server does.
			w.Header().Set("Content-Encoding", "gzip")
			w.Write(data)
			return
		}
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(data))
		return
	}
	if r.Method == http.MethodDelete {
		v.mu.Lock()
		delete(v.chunks, fid)
		v.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
		return
	}
	reader, err := r.MultipartReader()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	part, err := reader.NextPart()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	data, err := io.ReadAll(part)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	v.mu.Lock()
	v.chunks[fid] = data
	v.gzipped[fid] = part.Header.Get("Content-Encoding") == "gzip"
	v.uploads = append(v.uploads, Upload{FileID: fid, Fsync: r.URL.Query().Get("fsync") == "true"})
	v.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"name": fid, "size": len(data)})
}

// Uploads returns the chunk writes received so far.
func (v *Volume) Uploads() []Upload {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]Upload(nil), v.uploads...)
}

// Assigns returns the volume assignments the filer answered.
func (v *Volume) Assigns() []*filer_pb.AssignVolumeRequest {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]*filer_pb.AssignVolumeRequest(nil), v.assigns...)
}
