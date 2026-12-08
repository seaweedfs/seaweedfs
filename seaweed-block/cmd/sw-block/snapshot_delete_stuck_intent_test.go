package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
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
	*memChunkStore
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
			dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) {
				return repairProbeFiler{mem, tc.timeout}, func() error { return nil }, nil
			}
			code, out, diag = runChunk(append(append([]string{"repair-intent", "apply"}, args...), "--expect", string(report.Expect))...)
			if code != 1 || !strings.Contains(out, "filer_chunk_condition") || chunkErrorOut(t, out).Code != "not_admitted" {
				t.Fatalf("apply exit=%d: %s %s", code, out, diag)
			}
			got, found, err := st.ReadHead(context.Background())
			if err != nil || !found || !reflect.DeepEqual(before, got) {
				t.Fatalf("probe failure changed volume HEAD: %+v %v", got, err)
			}
		})
	}
}
