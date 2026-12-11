package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"path"
	"reflect"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// OBS T7 (rule O5), through the command: a snapshot delete behind a
// published delete intent whose page the filer no longer has answers
// delete_intent_stuck, not retryable, naming the intent, with exit 1. The
// command does not retry it as layout_busy.
func TestSnapshotDeleteCLIBehindAnIntentWithoutItsPageIsTypedStuck(t *testing.T) {
	testStuckDeleteIntent(t)
}

func testStuckDeleteIntent(t *testing.T) (*memChunkStore, chunkstore.VolumeRef, *chunkstore.LayoutStore, layout.Head) {
	t.Helper()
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
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Test fixture only: a second snapshot of the same image, both stamped.
	h.Snapshots["weekly"] = h.Snapshots["daily"]
	stamped, _, err := h.StampSnapshotGenerations()
	if err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateHead(ctx, h.Gen, stamped, layout.CauseSnapshotUnchanged); err != nil {
		t.Fatal(err)
	}
	h, _, err = st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first, err := st.AdmitSnapshotDeleteOperation(ctx, "delete-daily", "daily", chunkstore.SnapshotDeleteTarget(st, "daily", 0))
	if err != nil {
		t.Fatal(err)
	}
	if done, err := cat.RunSnapshotDeleteOperation(ctx, v, first, nil); err != nil || done.State != "succeeded" {
		t.Fatalf("first delete: %+v %v", done, err)
	}
	h, _, err = st.ReadHead(ctx)
	if err != nil || h.List == nil {
		t.Fatalf("first delete left no intent: %v", err)
	}
	rel, err := h.List.Ref.Path()
	if err != nil {
		t.Fatal(err)
	}
	page := path.Join(defaultChunkPathCLI, v.Dir(), rel)
	if err := mem.DeleteEntry(ctx, path.Dir(page), path.Base(page), nil); err != nil {
		t.Fatal(err)
	}
	op, err := st.AdmitSnapshotDeleteOperation(ctx, "delete-weekly", "weekly", chunkstore.SnapshotDeleteTarget(st, "weekly", 0))
	if err != nil {
		t.Fatal(err)
	}
	var out, diag bytes.Buffer
	answer, err := chunkCatalogSnapshotDeleteAnswer(ctx, cat, v, op, nil, false, &diag)
	exit := chunkResult("snapshot-delete", answer, err, &out, &diag)
	body := chunkErrorOut(t, out.String())
	intent := fmt.Sprintf("daily@%d", h.List.Target.Gen)
	if exit != chunkExitFailed || body.Code != "delete_intent_stuck" || body.Retryable || !strings.Contains(body.Message, intent) || !strings.Contains(body.Message, "known issue") || !strings.Contains(body.Message, "take no destructive step") {
		t.Fatalf("exit=%d answer=%+v; want exit %d delete_intent_stuck, not retryable, naming %s", exit, body, chunkExitFailed, intent)
	}
	after, _, err := st.ReadHead(ctx)
	if err != nil || after.Gen != h.Gen || after.List == nil || after.List.Ref != h.List.Ref {
		t.Fatalf("the answer changed HEAD: before gen %d after %+v err %v", h.Gen, after, err)
	}
	return mem, v, st, h
}

func TestRepairDeleteIntentCLIClosure(t *testing.T) {
	_, v, st, before := testStuckDeleteIntent(t)
	args := volArgs("volume", v)
	code, out, diag := runChunk(append([]string{"repair-intent", "inspect"}, cliArgs("", args)[1:]...)...)
	var report struct {
		State  string
		Expect json.RawMessage
	}
	if err := json.Unmarshal([]byte(out), &report); code != 0 || err != nil || report.State != "stuck" || len(report.Expect) == 0 {
		t.Fatalf("inspect exit=%d: %s %s (%v)", code, out, diag, err)
	}
	code, out, diag = runChunk(append([]string{"repair-intent", "apply"}, cliArgs("", args, []string{"--expect", string(report.Expect)})[1:]...)...)
	if code != 0 || !strings.Contains(out, "cleared") || !strings.Contains(out, "stay allocated") {
		t.Fatalf("apply exit=%d: %s %s", code, out, diag)
	}
	after, _, err := st.ReadHead(context.Background())
	if err != nil || after.Gen != before.Gen+1 || after.List != nil || after.Snapshots["weekly"].Root != before.Snapshots["weekly"].Root {
		t.Fatalf("repair changed more than the cursor: %+v %v", after, err)
	}
	code, out, diag = runChunk(cliArgs("snapshot-delete", args, []string{"--name", "weekly", "--request-id", "after-repair"})...)
	if code != 0 {
		t.Fatalf("subsequent delete exit=%d: %s %s", code, out, diag)
	}
}

type repairProbeFiler struct {
	*repairFaultFiler
	timeout bool
}

func (f repairProbeFiler) UpdateEntryIfChunks(ctx context.Context, dir string, e *filerpb.Entry, expect map[string][]byte, _ []string) error {
	if f.timeout {
		return context.DeadlineExceeded
	}
	return f.UpdateEntry(ctx, dir, e, expect)
}

func TestRepairDeleteIntentCLIRequiresGuard(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout bool
	}{{"ignores condition", false}, {"timeout", true}} {
		t.Run(tc.name, func(t *testing.T) {
			mem, v, st, before := testStuckDeleteIntent(t)
			args := cliArgs("", volArgs("volume", v))[1:]
			code, out, diag := runChunk(append([]string{"repair-intent", "inspect"}, args...)...)
			var report struct{ Expect json.RawMessage }
			if err := json.Unmarshal([]byte(out), &report); code != 0 || err != nil || len(report.Expect) == 0 {
				t.Fatalf("inspect exit=%d: %s %s %v", code, out, diag, err)
			}
			tracked := &repairFaultFiler{memChunkStore: mem, target: path.Join(defaultChunkPathCLI, v.Dir())}
			dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) {
				return repairProbeFiler{tracked, tc.timeout}, func() error { return nil }, nil
			}
			code, out, diag = runChunk(append(append([]string{"repair-intent", "apply"}, args...), "--expect", string(report.Expect))...)
			if code != 1 || !strings.Contains(out, "filer_chunk_condition") || chunkErrorOut(t, out).Code != "not_admitted" {
				t.Fatalf("apply exit=%d: %s %s", code, out, diag)
			}
			got, found, err := st.ReadHead(context.Background())
			if err != nil || !found || !reflect.DeepEqual(before, got) || tracked.writes != 0 {
				t.Fatalf("probe failure changed volume HEAD: %+v %v", got, err)
			}
		})
	}
}

type repairFaultFiler struct {
	*memChunkStore
	target, page     string
	headErr, pageErr error
	pageEntry        *filerpb.Entry
	writeErr         error
	blobErr          error
	blobReads        int
	writes           int
}

func (f *repairFaultFiler) Get(ctx context.Context, fid string) ([]byte, error) {
	if f.pageEntry != nil && len(f.pageEntry.Chunks) == 1 && fid == f.pageEntry.Chunks[0].FileId {
		f.blobReads++
		if f.blobErr != nil {
			return nil, f.blobErr
		}
	}
	return f.memChunkStore.Get(ctx, fid)
}

func (f *repairFaultFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	switch {
	case dir == f.target && name == layout.HeadName && f.headErr != nil:
		return nil, f.headErr
	case path.Join(dir, name) == f.page && f.pageErr != nil:
		return nil, f.pageErr
	case path.Join(dir, name) == f.page && f.pageEntry != nil:
		return f.pageEntry, nil
	default:
		return f.memChunkStore.LookupEntry(ctx, dir, name)
	}
}

func (f *repairFaultFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, exclusive bool) error {
	if dir == f.target && e.Name == layout.HeadName {
		f.writes++
	}
	return f.memChunkStore.CreateEntry(ctx, dir, e, exclusive)
}

func (f *repairFaultFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if dir == f.target && e.Name == layout.HeadName {
		f.writes++
		if f.writeErr != nil {
			if status.Code(f.writeErr) == codes.Internal {
				if err := f.memChunkStore.UpdateEntry(ctx, dir, e, expected); err != nil {
					return err
				}
			}
			return f.writeErr
		}
	}
	return f.memChunkStore.UpdateEntry(ctx, dir, e, expected)
}

func repairPageWithMissingNeedle(f *repairFaultFiler) {
	f.pageEntry = &filerpb.Entry{Name: path.Base(f.page), Extended: map[string][]byte{
		"swb.layout.kind": []byte("object"), "swb.layout.session": []byte("page"),
	}, Attributes: &filerpb.FuseAttributes{FileSize: 1}, Chunks: []*filerpb.FileChunk{{FileId: "1,missing", Size: 1}}}
}

func TestRepairDeleteIntentCLIWriteBoundary(t *testing.T) {
	for _, row := range []struct {
		name   string
		fault  func(*repairFaultFiler)
		writes int
		code   string
	}{
		{"lookup internal", func(f *repairFaultFiler) { f.headErr = status.Error(codes.Internal, "read failed") }, 0, "internal"},
		{"page timeout", func(f *repairFaultFiler) { f.pageErr = context.DeadlineExceeded }, 0, "remote_unavailable"},
		{"corrupt page", func(f *repairFaultFiler) { f.pageEntry = &filerpb.Entry{IsDirectory: true} }, 0, "internal"},
		{"page entry with missing blob", repairPageWithMissingNeedle, 1, "cleared"},
		{"volume unavailable", func(f *repairFaultFiler) {
			repairPageWithMissingNeedle(f)
			f.blobErr = status.Error(codes.Unavailable, "volume server unavailable")
		}, 0, "remote_unavailable"},
		{"volume lookup not found", func(f *repairFaultFiler) {
			repairPageWithMissingNeedle(f)
			f.blobErr = status.Error(codes.NotFound, "volume lookup has no locations")
		}, 0, "not_found"},
		{"needle read canceled", func(f *repairFaultFiler) {
			repairPageWithMissingNeedle(f)
			f.blobErr = context.Canceled
		}, 0, "canceled"},
		{"lost reply", func(f *repairFaultFiler) { f.writeErr = status.Error(codes.Internal, "reply lost") }, 1, "outcome_unknown"},
		{"write denied", func(f *repairFaultFiler) { f.writeErr = status.Error(codes.PermissionDenied, "write denied") }, 1, "not_authorized"},
	} {
		t.Run(row.name, func(t *testing.T) {
			mem, v, st, h := testStuckDeleteIntent(t)
			args := cliArgs("", volArgs("volume", v))[1:]
			code, out, diag := runChunk(append([]string{"repair-intent", "inspect"}, args...)...)
			var report struct{ Expect json.RawMessage }
			if err := json.Unmarshal([]byte(out), &report); code != 0 || err != nil || len(report.Expect) == 0 {
				t.Fatalf("inspection: %d %s %s %v", code, out, diag, err)
			}
			rel, err := h.List.Ref.Path()
			if err != nil {
				t.Fatal(err)
			}
			target := path.Join(defaultChunkPathCLI, v.Dir())
			f := &repairFaultFiler{memChunkStore: mem, target: target, page: path.Join(target, rel)}
			row.fault(f)
			if f.pageEntry != nil && !f.pageEntry.IsDirectory {
				f.pageEntry.Extended["swb.layout.volume"] = []byte(v.ID.String())
			}
			dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) { return f, func() error { return nil }, nil }
			code, out, diag = runChunk(append(append([]string{"repair-intent", "apply"}, args...), "--expect", string(report.Expect))...)
			if row.code == "cleared" {
				if code != 0 || f.writes != 1 || !strings.Contains(out, `"state":"cleared"`) {
					t.Fatalf("missing needle was not repaired: writes=%d exit=%d %s %s", f.writes, code, out, diag)
				}
			} else if code == 0 || f.writes != row.writes || chunkErrorOut(t, out).Code != row.code {
				t.Fatalf("writes=%d want=%d exit=%d code want=%s: %s %s", f.writes, row.writes, code, row.code, out, diag)
			}
			if f.pageEntry != nil && len(f.pageEntry.Chunks) == 1 && f.blobReads == 0 {
				t.Fatal("fixture never tried to fetch the page needle")
			}
			got, found, err := st.ReadHead(context.Background())
			if err != nil || !found {
				t.Fatalf("read final HEAD: %v %v", found, err)
			}
			if row.name == "lost reply" || row.code == "cleared" {
				if got.Gen != h.Gen+1 || got.List != nil {
					t.Fatalf("repair did not land the clear: %+v", got)
				}
			} else if !reflect.DeepEqual(h, got) {
				t.Fatalf("refusal changed HEAD: %+v", got)
			}

		})
	}
}
