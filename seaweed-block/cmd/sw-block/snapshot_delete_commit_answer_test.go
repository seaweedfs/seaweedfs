package main

import (
	"context"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type cliDeleteCommitReplyStore struct {
	targetDir string
	*memChunkStore
	code       codes.Code
	armed      bool
	applied    int
	blockReads bool
}

func (s *cliDeleteCommitReplyStore) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if err := s.memChunkStore.UpdateEntry(ctx, dir, e, expected); err != nil {
		return err
	}
	if s.armed && dir == s.targetDir && e.Name == layout.HeadName {
		s.armed = false
		s.applied++
		s.blockReads = true
		return answer.Record(answer.PossiblyAdmitted, status.Error(s.code, "delete commit applied; reply lost"))
	}
	return nil
}

func (s *cliDeleteCommitReplyStore) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if s.blockReads && dir == s.targetDir && name == layout.HeadName {
		return nil, status.Error(s.code, "confirmation read unavailable after lost commit")
	}
	return s.memChunkStore.LookupEntry(ctx, dir, name)
}

// Pin the current public CLI path independently of the holder HTTP endpoint.
// The CLI executes the real catalog delete, not a work-override callback.
func TestSnapshotDeleteCLILostCommitReplyResumesSameRequest(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded} {
		t.Run(code.String(), func(t *testing.T) {
			ctx := context.Background()
			mem := newMemChunkStore()
			useMemChunkStore(t, mem)
			v := cliVolume(t, mem, "v1", "daily")
			cat, err := chunkstore.NewBCatalog(mem, mem, defaultChunkPathCLI)
			if err != nil {
				t.Fatal(err)
			}
			st, err := cat.Store(v)
			if err != nil {
				t.Fatal(err)
			}
			toVersion1(t, st)
			fault := &cliDeleteCommitReplyStore{memChunkStore: mem, code: code, armed: true, targetDir: defaultChunkPathCLI + "/" + v.Dir()}
			dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
				return fault, func() error { return nil }, nil
			}
			readClusterFormatLevel = func(context.Context, string) (uint32, error) { return 1, nil }
			args := cliArgs("snapshot-delete", volArgs("volume", v), []string{"--name", "daily", "--request-id", "delete-original"})
			exit, out, logs := runChunk(args...)
			body := chunkErrorOut(t, out)
			if exit != 3 || body.Code != "outcome_unknown" || !body.Retryable || !strings.Contains(logs, "request id delete-original ") || !strings.Contains(logs, "keep the same --request-id") {
				t.Fatalf("lost commit settled as refusal: exit=%d body=%+v stderr=%s", exit, body, logs)
			}
			h, found, err := st.ReadHead(ctx)
			if err != nil || !found {
				t.Fatalf("HEAD: %v %v", found, err)
			}
			if fault.applied != 1 {
				t.Fatalf("delete writes=%d", fault.applied)
			}
			if _, present := h.Snapshots["daily"]; present {
				t.Fatal("fault did not follow logical deletion")
			}
			op, found, err := st.ReadSnapshotOperation(ctx, "delete-original", "delete")
			if err != nil || !found || (op.State != "stalled" && op.State != "running") {
				t.Fatalf("resumable receipt: %+v found=%v err=%v", op, found, err)
			}
			fault.blockReads = false // The store recovers before the same-ID resume.
			exit, out, logs = runChunk(args...)
			if exit != 0 || !strings.Contains(out, `"name":"daily"`) || !strings.Contains(logs, "request id delete-original ") || !strings.Contains(logs, "instance "+op.Instance+" ") {
				t.Fatalf("same request did not recover: exit=%d out=%s stderr=%s", exit, out, logs)
			}
			after, _, err := st.ReadHead(ctx)
			if err != nil || after.Gen != h.Gen {
				t.Fatalf("resume republished HEAD: before=%d after=%d err=%v", h.Gen, after.Gen, err)
			}
		})
	}
}
