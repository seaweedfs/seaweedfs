package volume

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestNewSnapshotNameRefusedBeforeControlOrStore(t *testing.T) {
	for _, name := range []string{"", "bad/name", "../x", strings.Repeat("n", 300), ".", ".."} {
		t.Run(name, func(t *testing.T) {
			ctl := &fakeChunkControl{}
			body, _ := json.Marshal(map[string]string{"volumeID": "v1", "name": name, "requestID": "r1"})
			req := httptest.NewRequest(http.MethodPost, "/chunk/snapshot", strings.NewReader(string(body)))
			req.RemoteAddr = "127.0.0.1:5555"
			req.Header.Set("Prefer", "respond-async")
			w := httptest.NewRecorder()
			chunkServer(t, ctl, true).chunkMux().ServeHTTP(w, req)
			if w.Code != 400 || !strings.Contains(w.Body.String(), "invalid_name") || ctl.calls != 0 {
				t.Fatalf("status=%d body=%s calls=%d", w.Code, w.Body, ctl.calls)
			}
			var c *chunkControl
			_, err := c.startSnapshotOperation(context.Background(), "v1", ChunkSnapshotRequest{Name: name})
			var ce *chunkstore.CatalogError
			if !errors.As(err, &ce) || ce.Code != "invalid_name" {
				t.Fatalf("admission: %v", err)
			}
			_, err = c.snapshotOperationAttempt(context.Background(), "v1", ChunkSnapshotRequest{Name: name}, nil)
			if !errors.As(err, &ce) || ce.Code != "invalid_name" {
				t.Fatalf("attempt: %v", err)
			}
		})
	}
}
