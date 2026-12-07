package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A fake filer transport at the conditional HEAD write boundary. Possibly
// admitted means the backend applied that exact delete and its reply was lost;
// Unsent never calls the backend. Setup writes pass through unarmed.
type deleteCommitReplyFiler struct {
	*adapterManifestFiler
	armed    bool
	phase    answer.Phase
	code     codes.Code
	attempts int
	applied  int
}

func (f *deleteCommitReplyFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if !f.armed || e.Name != layout.HeadName {
		return f.adapterManifestFiler.UpdateEntry(ctx, dir, e, expected)
	}
	f.attempts++
	if f.phase == answer.PossiblyAdmitted {
		if err := f.adapterManifestFiler.UpdateEntry(ctx, dir, e, expected); err != nil {
			return err
		}
		f.applied++
	}
	return answer.Record(f.phase, status.Error(f.code, "delete HEAD commit reply unavailable"))
}

func TestSnapshotDeleteCommitReplyFailureHTTP(t *testing.T) {
	for _, version := range []int{0, 1} {
		for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded} {
			for _, phase := range []answer.Phase{answer.Unsent, answer.PossiblyAdmitted} {
				t.Run(fmt.Sprintf("v%d/%s/%s", version, code, phase), func(t *testing.T) {
					ctx := context.Background()
					f := &deleteCommitReplyFiler{adapterManifestFiler: &adapterManifestFiler{Filer: chunkstore.NewMemFiler(), blobs: map[string][]byte{}}, phase: phase, code: code}
					cat, err := chunkstore.NewBCatalog(f, f, "/chunks")
					if err != nil {
						t.Fatal(err)
					}
					id, err := layout.NewVolumeID()
					if err != nil {
						t.Fatal(err)
					}
					ref := chunkstore.VolumeRef{Name: "v1", ID: id}
					if _, err := cat.CreateVolume(ctx, ref, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
						t.Fatal(err)
					}
					st, _ := cat.Store(ref)
					root := emptyImageRoot(t, st)
					h, _, err := st.ReadHead(ctx)
					if err != nil {
						t.Fatal(err)
					}
					h.Version = version
					gen := uint64(0)
					if version == 1 {
						gen = h.Gen + 1
					}
					h.Snapshots = map[string]layout.Snapshot{"daily": {Root: root, Gen: gen}}
					if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
						t.Fatal(err)
					}
					before, _, err := st.ReadHead(ctx)
					if err != nil {
						t.Fatal(err)
					}
					server := chunkServer(t, NewChunkControl(&fakeChunkProvider{level: 1}, cat, ref), true)
					t.Cleanup(func() {
						closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
						defer cancel()
						if err := server.Close(closeCtx); err != nil {
							t.Error(err)
						}
					})
					f.armed = true
					req := httptest.NewRequest(http.MethodPost, "/chunk/snapshot/delete", bytes.NewBufferString(`{"volumeID":"v1","name":"daily"}`))
					req.RemoteAddr = "127.0.0.1:4444"
					response := httptest.NewRecorder()
					server.chunkMux().ServeHTTP(response, req)
					f.armed = false
					after, _, err := st.ReadHead(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if f.attempts != 1 {
						t.Fatalf("commit attempts=%d HTTP=%d body=%s", f.attempts, response.Code, response.Body.String())
					}
					var body struct {
						Code      string `json:"code"`
						Retryable bool   `json:"retryable"`
					}
					if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
						t.Fatal(err)
					}
					if phase == answer.Unsent {
						if f.applied != 0 || after.Gen != before.Gen || response.Code != 500 || body.Code != "internal" || body.Retryable {
							t.Fatalf("pre-send class/HEAD changed: applied=%d HTTP=%d body=%s", f.applied, response.Code, response.Body.String())
						}
						return
					}
					if f.applied != 1 {
						t.Fatal("commit did not reach backend")
					}
					if _, present := after.Snapshots["daily"]; present {
						t.Fatal("delete was not applied")
					}
					if version == 1 {
						// The operation path can prove absence by rereading HEAD;
						// a lost commit answer must not replace this definite result.
						if response.Code != http.StatusOK || !bytes.Contains(response.Body.Bytes(), []byte(`"state":"deleted"`)) {
							t.Fatalf("settled delete lost success: HTTP=%d body=%s", response.Code, response.Body.String())
						}
						return
					}
					if response.Code != http.StatusServiceUnavailable || body.Code != "outcome_unknown" || !body.Retryable {
						t.Fatalf("applied delete misreported: HTTP=%d body=%s", response.Code, response.Body.String())
					}
				})
			}
		}
	}
}
