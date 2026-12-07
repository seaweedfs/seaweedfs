package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The provider really publishes the snapshot before its reply is lost. This
// pins the HTTP error projection separately from asynchronous worker routing.
func TestSnapshotPostcommitTransportFailureIsUnknown(t *testing.T) {
	for _, transport := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded} {
		t.Run(transport.String(), func(t *testing.T) {
			ctx := context.Background()
			dp, f, s, head := limitVolume(t)
			if _, err := s.Write(0, bytes.Repeat([]byte{'X'}, 4096)); err != nil {
				t.Fatal(err)
			}
			p := &snapshotOperationAnswerFault{DurableProvider: dp, after: func(context.Context, layout.Head) error { return status.Error(transport, "publication answer lost") }}
			req := ChunkSnapshotRequest{Name: "daily", RequestID: "original-publication"}
			_, err := snapshotNow(NewChunkControl(p, f.Catalog, f.Ref), ctx, "v1", req)
			if status.Code(err) != transport {
				t.Fatalf("transport fault not reached: %v", err)
			}
			if _, found := head().Snapshots[req.Name]; !found {
				t.Fatal("fixture did not publish snapshot")
			}
			response := httptest.NewRecorder()
			writeChunkFailure(response, err)
			var answer struct {
				Code      string `json:"code"`
				Retryable bool   `json:"retryable"`
			}
			if err := json.Unmarshal(response.Body.Bytes(), &answer); err != nil {
				t.Fatal(err)
			}
			if response.Code != http.StatusServiceUnavailable || answer.Code != "outcome_unknown" || !answer.Retryable {
				t.Fatalf("published snapshot misreported: HTTP=%d body=%s", response.Code, response.Body.String())
			}
		})
	}
}
