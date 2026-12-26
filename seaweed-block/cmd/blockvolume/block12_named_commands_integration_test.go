//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"context"
	"encoding/json"
	"path"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// Against a REAL filer, by the real command: a named volume is created
// and deleted against the store with no --master given at all. The delete
// removes everything under ids/<id>/ (the directories too, as a filer lists
// them), a rerun on the deleted volume removes what landed since, and the
// unnamed volume beside it is untouched. No holder attaches the named volume
// here.
//
// Then a second volume in THE STATE A DELETE KILLED AFTER ITS ACCEPTED MARK
// LEAVES, with its sweep half done. That state is MADE BY THAT SAME MARK
// WRITE from this test and by removing some objects by hand, NOT by killing
// the command binary (it has no pause point and none is added). The objects
// under the id are counted, the real command runs with the same (id,
// generation), and they are counted again: it answers FINISHED and leaves 0.
func TestBlock12NamedCommands_CreateAndDeleteAgainstTheStore(t *testing.T) {
	env := startHandoffEnv(t, 1)
	// Each invocation is written out literally: the CLI's argument guard
	// (cmd/sw-block, TestIntegrationTestInvocationsParse) reads them here.
	answer := func(out, errOut string, code int) (map[string]any, string, int) {
		var a map[string]any
		_ = json.Unmarshal([]byte(out), &a)
		return a, strings.TrimSpace(out) + " " + strings.TrimSpace(errOut), code
	}
	create := func() (map[string]any, string, int) {
		t.Helper()
		return answer(env.h.run(t, "ops", "chunk", "named-create", "--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--name", "n1", "--size-bytes", "268435456"))
	}
	createOtherSize := func() (map[string]any, string, int) {
		t.Helper()
		return answer(env.h.run(t, "ops", "chunk", "named-create", "--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--name", "n1", "--size-bytes", "536870912"))
	}
	var at string // the exact version the delete is authorised for: the created id and its generation
	del := func() (map[string]any, string, int) {
		t.Helper()
		return answer(env.h.run(t, "ops", "chunk", "named-delete", "--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--name", "n1", "--at", at))
	}
	create2 := func() (map[string]any, string, int) {
		t.Helper()
		return answer(env.h.run(t, "ops", "chunk", "named-create", "--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--name", "n2", "--size-bytes", "268435456"))
	}
	var at2 string
	del2 := func() (map[string]any, string, int) {
		t.Helper()
		return answer(env.h.run(t, "ops", "chunk", "named-delete", "--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--name", "n2", "--at", at2))
	}
	const size = "268435456"
	a, text, code := create()
	if code != 0 || a["outcome"] != "CREATED" || a["state"] != layout.StateDetached {
		t.Fatalf("named-create: exit %d: %s", code, text)
	}
	id, err := layout.ParseVolumeID(a["id"].(string))
	if err != nil {
		t.Fatal(err)
	}
	at = id.String() + ",1" // a created record is at generation 1
	if a, text, code = create(); code != 0 || a["outcome"] != "EXISTS" || a["id"] != id.String() {
		t.Fatalf("rerun: exit %d: %s; want EXISTS with the same id and exit 0", code, text)
	}
	if _, text, code = createOtherSize(); code == 0 || !strings.Contains(text, "CONFLICT") || !strings.Contains(text, "size_bytes="+size) {
		t.Fatalf("another size: exit %d: %s; want CONFLICT reporting the existing size", code, text)
	}

	ctx := context.Background()
	client := env.cluster.client(t, env.chunkPath)
	cat, err := chunkstore.NewBCatalog(client, client, env.chunkPath)
	if err != nil {
		t.Fatal(err)
	}
	ref, h, err := cat.OpenNamed(ctx, "n1")
	if err != nil || ref.ID != id || h.State != layout.StateDetached || h.Current == nil || *h.Current != layout.EmptyRoot {
		t.Fatalf("the created record: %+v %v", h, err)
	}
	own := path.Join(env.chunkPath, layout.NamedObjectsDir, id.String())
	plant := func(rel string) {
		t.Helper()
		if err := client.CreateEntry(ctx, path.Join(own, path.Dir(rel)), &filerpb.Entry{Name: path.Base(rel), Content: []byte("x")}, true); err != nil {
			t.Fatalf("plant %s: %v", rel, err)
		}
	}
	for _, rel := range []string{"pool/0/chunk", "seg/segment", "root/root", "list/page", "RETENTION", "operations/" + id.String() + "-0000000000000001/op-0000000000000001", "unknown-kind/deeper/object"} {
		plant(rel)
	}
	if a, text, code = del(); code != 0 || a["outcome"] != "DELETED" || a["matched"] != "id and generation" || a["state"] != layout.StateDeleted || a["id"] != id.String() || a["gen"] != float64(3) {
		t.Fatalf("named-delete: exit %d: %s; want DELETED of (id, 3)", code, text)
	}
	if removed, _ := a["removed"].([]any); len(removed) != 7 {
		t.Fatalf("named-delete reported %v, want the seven planted objects", a["removed"])
	}
	left, err := client.ListEntries(ctx, own, "", "", 100)
	if err != nil || len(left) != 0 {
		t.Fatalf("after Deleted, ids/<id>/ lists %d entries (%v): %v", len(left), err, left)
	}
	plant("pool/3/late")
	if a, text, code = del(); code != 0 || a["outcome"] != "ALREADY_DELETED" || a["matched"] != "id only" || a["gen"] != float64(3) {
		t.Fatalf("named-delete rerun: exit %d: %s; want ALREADY_DELETED, matched by id only", code, text)
	}
	if removed, _ := a["removed"].([]any); len(removed) != 1 || removed[0] != "pool/3/late" {
		t.Fatalf("the rerun reported %v, want pool/3/late", a["removed"])
	}
	if left, err = client.ListEntries(ctx, own, "", "", 100); err != nil || len(left) != 0 {
		t.Fatalf("after the rerun, ids/<id>/ lists %d entries (%v)", len(left), err)
	}
	if _, text, code = create(); code == 0 {
		t.Fatalf("create over a deleted name succeeded: %s", text)
	}
	// A delete with no version, and one at a version the record is not at:
	// refused, the record printed.
	if _, text, code = answer(env.h.run(t, "ops", "chunk", "named-delete", "--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--name", "n1")); code == 0 || !strings.Contains(text, "target not named") || !strings.Contains(text, "id "+id.String()) || !strings.Contains(text, "state deleted") {
		t.Fatalf("named-delete with no version: exit %d: %s; want a refusal that shows the record", code, text)
	}

	// The second volume: marked, half swept, then the real command.
	if a, text, code = create2(); code != 0 || a["outcome"] != "CREATED" {
		t.Fatalf("named-create n2: exit %d: %s", code, text)
	}
	id2, err := layout.ParseVolumeID(a["id"].(string))
	if err != nil {
		t.Fatal(err)
	}
	at2 = id2.String() + ",1"
	if _, text, code = answer(env.h.run(t, "ops", "chunk", "named-delete", "--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--name", "n2", "--at", id2.String()+",9")); code == 0 || !strings.Contains(text, "generation 1") || !strings.Contains(text, "state detached") || !strings.Contains(text, "nothing deleted") {
		t.Fatalf("named-delete at a version the record is not at: exit %d: %s; want a final refusal that shows the record", code, text)
	}
	ref2, _, err := cat.OpenNamed(ctx, "n2")
	if err != nil {
		t.Fatal(err)
	}
	own2 := path.Join(env.chunkPath, layout.NamedObjectsDir, id2.String())
	planted := []string{"pool/0/a", "pool/0/b", "pool/1/c", "seg/s1", "seg/s2", "root/r", "list/page"}
	for _, rel := range planted {
		if err := client.CreateEntry(ctx, path.Join(own2, path.Dir(rel)), &filerpb.Entry{Name: path.Base(rel), Content: []byte("x")}, true); err != nil {
			t.Fatalf("plant %s: %v", rel, err)
		}
	}
	var count func(dir string) int
	count = func(dir string) int {
		es, err := client.ListEntries(ctx, dir, "", "", 1000)
		if err != nil {
			t.Fatalf("list %s: %v", dir, err)
		}
		n := 0
		for _, e := range es {
			if e.GetIsDirectory() {
				n += count(path.Join(dir, e.Name))
			} else {
				n++
			}
		}
		return n
	}
	store2, err := cat.Store(ref2)
	if err != nil {
		t.Fatal(err)
	}
	if _, wrote, err := layout.RunMarkDeletingDetachedAt(ctx, store2, layout.At{VolumeID: id2, Gen: 1}); err != nil || !wrote {
		t.Fatalf("the mark write: wrote %t, %v", wrote, err)
	}
	for _, rel := range planted[:3] { // a sweep that died halfway
		if err := client.DeleteEntry(ctx, path.Join(own2, path.Dir(rel)), path.Base(rel), nil); err != nil {
			t.Fatalf("remove %s by hand: %v", rel, err)
		}
	}
	before := count(own2)
	if before != len(planted)-3 {
		t.Fatalf("objects under the id before the command: %d, want %d", before, len(planted)-3)
	}
	if a, text, code = del2(); code != 0 || a["outcome"] != "FINISHED" || a["matched"] != "id only" || a["state"] != layout.StateDeleted || a["id"] != id2.String() || a["gen"] != float64(3) {
		t.Fatalf("named-delete on the half-swept Deleting volume: exit %d: %s; want FINISHED of (id, 3), matched by id only", code, text)
	}
	removed2, _ := a["removed"].([]any)
	after := count(own2)
	t.Logf("NAMED-DELETE-RESUME: the state a delete killed after its accepted mark leaves, MADE BY THAT SAME MARK WRITE from the test and by removing %d of %d objects by hand, not by killing the command binary (it has no pause point and none is added); objects under the id counted: %d; the real command with the same (id, g) answered %v and removed %d; counted again: %d", 3, len(planted), before, a["outcome"], len(removed2), after)
	if len(removed2) != before || after != 0 {
		t.Fatalf("the command removed %d of %d and left %d; want all and 0", len(removed2), before, after)
	}
	if left, err := client.ListEntries(ctx, own2, "", "", 100); err != nil || len(left) != 0 {
		t.Fatalf("after the command, ids/<id>/ lists %d entries (%v)", len(left), err)
	}

	// The unnamed volume beside it is as it was.
	if show, _ := env.h.command(t, env.chunkShow()...); !strings.Contains(show, `"VolumeID"`) {
		t.Fatalf("the unnamed volume's show after the named commands: %s", show)
	}
}
