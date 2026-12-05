package volume

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// GET /status/chunk?volume= answers the served volume's space accounting
// and retention policy; the usual chunk-route guards apply.
func TestStatusServer_StatusChunkUsage(t *testing.T) {
	fake := &fakeChunkControl{usage: chunkstore.Usage{Snapshots: 1, Dependents: 2, OwnChunks: 3, ForeignChunks: 4, MetadataGuard: chunkstore.MetadataGuardChunks}}
	s := chunkServer(t, fake, true)
	w := serveStatusChunk(t, s, http.MethodGet, "/status/chunk?volume=v1")
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	var got chunkstore.Usage
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got != fake.usage {
		t.Fatalf("usage body %+v", got)
	}

	if w := serveStatusChunk(t, s, http.MethodGet, "/status/chunk?volume=v9"); w.Code != http.StatusNotFound {
		t.Fatalf("other volume: %d", w.Code)
	}
	if w := serveStatusChunk(t, s, http.MethodPost, "/status/chunk?volume=v1"); w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST: %d", w.Code)
	}
}

// The snapshot route carries the retention class through.
// classOperationControl records the request a snapshot operation is
// admitted with.
type classOperationControl struct {
	*fakeChunkControl
	got ChunkSnapshotRequest
}

func (c *classOperationControl) startSnapshotOperation(_ context.Context, _ string, req ChunkSnapshotRequest) (chunkstore.SnapshotOperation, error) {
	c.got = req
	return chunkstore.SnapshotOperation{ID: req.RequestID, Verb: "create", State: "accepted"}, nil
}

func (c *classOperationControl) readSnapshotOperation(context.Context, string, string, string, string, ...string) (chunkstore.SnapshotOperation, error) {
	return chunkstore.SnapshotOperation{}, errors.New("not read in this test")
}

func (c *classOperationControl) closeSnapshotOperations(context.Context) error { return nil }

func TestStatusServer_ChunkSnapshotCarriesClass(t *testing.T) {
	ctl := &classOperationControl{fakeChunkControl: &fakeChunkControl{}}
	s := chunkServer(t, ctl, true)
	req := httptest.NewRequest(http.MethodPost, "/chunk/snapshot", strings.NewReader(`{"volumeID":"v1","name":"s1","requestID":"r","class":"pinned"}`))
	req.RemoteAddr = "127.0.0.1:5555"
	req.Header.Set("Prefer", "respond-async")
	w := httptest.NewRecorder()
	s.chunkMux().ServeHTTP(w, req)
	if w.Code != http.StatusAccepted {
		t.Fatalf("snapshot: %d %s", w.Code, w.Body)
	}
	if ctl.got.Class != layout.ClassPinned || ctl.got.Name != "s1" || ctl.got.RequestID != "r" {
		t.Fatalf("class not passed through: %+v", ctl.got)
	}
}

func serveStatusChunk(t *testing.T, s *StatusServer, method, target string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	req.RemoteAddr = "127.0.0.1:5555"
	w := httptest.NewRecorder()
	s.handleStatusChunk(w, req)
	return w
}
