package weed_server

import (
	"context"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func newTxnTestServer(t *testing.T, seed map[string]*filer.Entry) (*FilerServer, *renameTestStore) {
	store := newRenameTestStore()
	for path, entry := range seed {
		entry.FullPath = util.FullPath(path)
		store.entries[path] = entry
	}
	f := newRenameTestFiler(t, store)
	f.DirBucketsPath = "/buckets"
	fs := &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
	return fs, store
}

// A versioned delete is a multi-entry object operation: drop the null version,
// write a delete marker, and flip the latest pointer. ObjectTransaction applies
// all three atomically under one lock keyed on the object path.
func TestObjectTransactionMultiEntry(t *testing.T) {
	now := time.Unix(1700000000, 0)
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/obj": {
			Attr:     filer.Attr{Inode: 1, Mtime: now, Crtime: now, Mode: 0644},
			Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("abc")},
		},
		"/buckets/b/obj/.versions": {
			Attr:     filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: 0755 | (1 << 31)},
			Extended: map[string][]byte{"latest": []byte("v1")},
		},
	})

	req := &filer_pb.ObjectTransactionRequest{
		LockKey: "/buckets/b/obj",
		Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_DELETE, Directory: "/buckets/b", Name: "obj"},
			{Type: filer_pb.ObjectMutation_PUT, Directory: "/buckets/b/obj/.versions", Entry: &filer_pb.Entry{
				Name:       "marker",
				Attributes: &filer_pb.FuseAttributes{Mtime: now.Unix(), FileMode: 0644, Inode: 3},
				Extended:   map[string][]byte{"isDeleteMarker": []byte("true")},
			}},
			{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/buckets/b/obj", Name: ".versions",
				SetExtended:        map[string][]byte{"latest": []byte("marker")},
				DeleteExtended:     nil,
				WormEnforcedAtTsNs: now.UnixNano()},
		},
	}

	resp, err := fs.ObjectTransaction(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if resp.Error != "" {
		t.Fatalf("unexpected response error: %q", resp.Error)
	}

	if _, ok := store.entries["/buckets/b/obj"]; ok {
		t.Errorf("null version should be deleted")
	}
	if _, ok := store.entries["/buckets/b/obj/.versions/marker"]; !ok {
		t.Errorf("delete marker should be created")
	}
	if got := string(store.entries["/buckets/b/obj/.versions"].Extended["latest"]); got != "marker" {
		t.Errorf("latest pointer = %q, want marker", got)
	}
	if got := store.entries["/buckets/b/obj/.versions"].WORMEnforcedAtTsNs; got != now.UnixNano() {
		t.Errorf("WORM stamp = %d, want %d", got, now.UnixNano())
	}
}

// A PATCH_EXTENDED mutation emits a metadata event (so the change replicates and
// subscribers see it), carrying both the prior and updated state in the diff.
func TestObjectTransactionPatchNotifies(t *testing.T) {
	queue := &captureQueue{}
	swapNotificationQueue(t, queue)

	now := time.Unix(1700000000, 0)
	fs, _ := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/obj/.versions": {
			Attr:     filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: 0755 | (1 << 31)},
			Extended: map[string][]byte{"latest": []byte("v1")},
		},
	})

	resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: "/buckets/b/obj",
		Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/buckets/b/obj", Name: ".versions",
				SetExtended: map[string][]byte{"latest": []byte("v2")}},
		},
	})
	if err != nil || resp.Error != "" {
		t.Fatalf("txn failed: err=%v resp=%q", err, resp.Error)
	}

	events := queue.snapshot()
	if len(events) != 1 {
		t.Fatalf("expected 1 metadata event from PATCH_EXTENDED, got %d", len(events))
	}
	ev := events[0].notification
	if ev.NewEntry == nil || string(ev.NewEntry.Extended["latest"]) != "v2" {
		t.Fatalf("event new entry latest = %q, want v2", ev.GetNewEntry().GetExtended()["latest"])
	}
	if ev.OldEntry == nil || string(ev.OldEntry.Extended["latest"]) != "v1" {
		t.Fatalf("event old entry latest = %q, want v1 (clone must preserve prior state)", ev.GetOldEntry().GetExtended()["latest"])
	}
}

// PATCH_EXTENDED with set_content replaces Entry.Content while merging Extended
// and preserving the rest; without set_content, Content is left untouched.
func TestObjectTransactionPatchContent(t *testing.T) {
	now := time.Unix(1700000000, 0)
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b": {
			Attr:     filer.Attr{Inode: 1, Mtime: now, Crtime: now, Mode: 0755 | (1 << 31)},
			Extended: map[string][]byte{"versioning": []byte("Enabled")},
			Content:  []byte("old-content"),
		},
	})

	// set_content replaces Content and merges an Extended key, preserving the
	// existing versioning key.
	resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: "/buckets/b",
		Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/buckets", Name: "b",
				SetContent: true, Content: []byte("encryption-blob"),
				SetExtended: map[string][]byte{"cors": []byte("yes")}},
		},
	})
	if err != nil || resp.Error != "" {
		t.Fatalf("patch set_content failed: err=%v resp=%q", err, resp.Error)
	}
	e := store.entries["/buckets/b"]
	if string(e.Content) != "encryption-blob" {
		t.Fatalf("content = %q, want encryption-blob", e.Content)
	}
	if string(e.Extended["versioning"]) != "Enabled" || string(e.Extended["cors"]) != "yes" {
		t.Fatalf("extended not merged: %v", e.Extended)
	}

	// A PATCH without set_content must not disturb Content.
	resp, err = fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: "/buckets/b",
		Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/buckets", Name: "b",
				SetExtended: map[string][]byte{"versioning": []byte("Suspended")}},
		},
	})
	if err != nil || resp.Error != "" {
		t.Fatalf("patch extended-only failed: err=%v resp=%q", err, resp.Error)
	}
	e = store.entries["/buckets/b"]
	if string(e.Content) != "encryption-blob" {
		t.Fatalf("content clobbered by extended-only patch: %q", e.Content)
	}
	if string(e.Extended["versioning"]) != "Suspended" {
		t.Fatalf("versioning = %q, want Suspended", e.Extended["versioning"])
	}
	if e.FileSize != 0 {
		t.Fatalf("directory FileSize must stay 0, got %d", e.FileSize)
	}

	// For a file, set_content syncs FileSize to the new content length, even when
	// the content shrinks.
	store.entries["/file"] = &filer.Entry{
		FullPath: "/file",
		Attr:     filer.Attr{Inode: 9, Mtime: now, Crtime: now, Mode: 0644, FileSize: 100},
		Content:  []byte("xxxxxxxxxxxxxxx"),
	}
	resp, err = fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: "/file",
		Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/", Name: "file",
				SetContent: true, Content: []byte("short")},
		},
	})
	if err != nil || resp.Error != "" {
		t.Fatalf("file patch failed: err=%v resp=%q", err, resp.Error)
	}
	if f := store.entries["/file"]; string(f.Content) != "short" || f.FileSize != uint64(len("short")) {
		t.Fatalf("file content=%q FileSize=%d, want short/5", f.Content, f.FileSize)
	}
}

// A failing precondition aborts before any mutation is applied.
func TestObjectTransactionPreconditionAborts(t *testing.T) {
	now := time.Unix(1700000000, 0)
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/obj": {
			Attr:     filer.Attr{Inode: 1, Mtime: now, Crtime: now, Mode: 0644},
			Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("abc")},
		},
	})

	req := &filer_pb.ObjectTransactionRequest{
		LockKey: "/buckets/b/obj",
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
			{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{`"zzz"`}},
		}},
		Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_DELETE, Directory: "/buckets/b", Name: "obj"},
		},
	}

	resp, err := fs.ObjectTransaction(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
		t.Fatalf("want PRECONDITION_FAILED, got %v (%q)", resp.ErrorCode, resp.Error)
	}
	if _, ok := store.entries["/buckets/b/obj"]; !ok {
		t.Errorf("object must survive a failed precondition")
	}
}

// A mutation's own precondition is checked under the same lock just before the
// mutation applies; a failure aborts the transaction at that mutation and is
// reported through failed_mutation, leaving earlier mutations' work visible.
func TestObjectTransactionMutationCondition(t *testing.T) {
	now := time.Unix(1700000000, 0)
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/bkt/obj": {
			Attr: filer.Attr{Inode: 1, Mtime: now, Crtime: now, Mode: 0644},
		},
	})

	mkReq := func() *filer_pb.ObjectTransactionRequest {
		return &filer_pb.ObjectTransactionRequest{
			LockKey: "/buckets/bkt/obj",
			Mutations: []*filer_pb.ObjectMutation{
				{Type: filer_pb.ObjectMutation_PUT, Directory: "/buckets/bkt", Entry: &filer_pb.Entry{
					Name:       "other",
					Attributes: &filer_pb.FuseAttributes{Mtime: now.Unix(), FileMode: 0644, Inode: 2},
				}, Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
					{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS},
				}}, ConditionKey: "/buckets/bkt/obj"},
				{Type: filer_pb.ObjectMutation_DELETE, Directory: "/buckets/bkt", Name: "obj"},
			},
		}
	}

	resp, err := fs.ObjectTransaction(context.Background(), mkReq())
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
		t.Fatalf("want PRECONDITION_FAILED, got %v (%q)", resp.ErrorCode, resp.Error)
	}
	if resp.FailedMutation == nil || *resp.FailedMutation != 0 {
		t.Fatalf("want failed_mutation=0, got %v", resp.FailedMutation)
	}
	if _, ok := store.entries["/buckets/bkt/other"]; ok {
		t.Errorf("PUT whose condition failed must not store an entry")
	}
	if _, ok := store.entries["/buckets/bkt/obj"]; !ok {
		t.Errorf("a failed mutation condition must abort before later mutations run")
	}

	// With the slot absent the same transaction applies both mutations.
	delete(store.entries, "/buckets/bkt/obj")
	resp, err = fs.ObjectTransaction(context.Background(), mkReq())
	if err != nil || resp.Error != "" {
		t.Fatalf("txn failed: err=%v resp=%q", err, resp.Error)
	}
	if _, ok := store.entries["/buckets/bkt/other"]; !ok {
		t.Errorf("condition satisfied: PUT entry missing")
	}
}

// The request-level condition keeps reporting no failed_mutation, so callers
// can tell it apart from a mutation's own guard.
func TestObjectTransactionMutationConditionVsRequest(t *testing.T) {
	now := time.Unix(1700000000, 0)
	fs, _ := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/bkt/obj": {
			Attr: filer.Attr{Inode: 1, Mtime: now, Crtime: now, Mode: 0644},
		},
	})

	resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: "/buckets/bkt/obj",
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
			{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS},
		}},
		Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_DELETE, Directory: "/buckets/bkt", Name: "obj"},
		},
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
		t.Fatalf("want PRECONDITION_FAILED, got %v (%q)", resp.ErrorCode, resp.Error)
	}
	if resp.FailedMutation != nil {
		t.Fatalf("request-level failure must not set failed_mutation, got %d", *resp.FailedMutation)
	}
}

// Deleting the latest version and recomputing re-points the pointer at the new
// highest-named remaining version; the scan runs under the transaction lock.
func TestObjectTransactionRecomputeLatest(t *testing.T) {
	now := time.Unix(1700000000, 0)
	ver := func(id string) *filer.Entry {
		return &filer.Entry{
			Attr:     filer.Attr{Inode: 10, Mtime: now, Crtime: now, Mode: 0644},
			Extended: map[string][]byte{"vid": []byte(id), "etag": []byte("etag-" + id)},
		}
	}
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/obj/.versions": {
			Attr: filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: 0755 | (1 << 31)},
			Extended: map[string][]byte{
				"latestVid": []byte("v3"), "latestEtag": []byte("etag-v3"), "latestName": []byte("v3.ver"),
			},
		},
		"/buckets/b/obj/.versions/v1.ver": ver("v1"),
		"/buckets/b/obj/.versions/v2.ver": ver("v2"),
		"/buckets/b/obj/.versions/v3.ver": ver("v3"),
	})

	recompute := func() *filer_pb.ObjectMutation {
		return &filer_pb.ObjectMutation{
			Type: filer_pb.ObjectMutation_RECOMPUTE_LATEST, Directory: "/buckets/b/obj", Name: ".versions",
			Recompute: &filer_pb.Recompute{
				ScanDir:      "/buckets/b/obj/.versions",
				Descending:   true,
				CopyExtended: map[string]string{"latestVid": "vid", "latestEtag": "etag"},
				NameToKey:    "latestName",
			},
		}
	}

	// Delete the latest (v3); recompute should pick v2.
	resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: "/buckets/b/obj",
		Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_DELETE, Directory: "/buckets/b/obj/.versions", Name: "v3.ver"},
			recompute(),
		},
	})
	if err != nil || resp.Error != "" {
		t.Fatalf("txn failed: err=%v resp=%q", err, resp.Error)
	}
	ptr := store.entries["/buckets/b/obj/.versions"].Extended
	if string(ptr["latestVid"]) != "v2" || string(ptr["latestEtag"]) != "etag-v2" || string(ptr["latestName"]) != "v2.ver" {
		t.Fatalf("after deleting v3, pointer = vid:%s etag:%s name:%s; want v2",
			ptr["latestVid"], ptr["latestEtag"], ptr["latestName"])
	}

	// Delete the remaining versions; recompute on an empty dir clears the pointer.
	resp, err = fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: "/buckets/b/obj",
		Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_DELETE, Directory: "/buckets/b/obj/.versions", Name: "v2.ver"},
			{Type: filer_pb.ObjectMutation_DELETE, Directory: "/buckets/b/obj/.versions", Name: "v1.ver"},
			recompute(),
		},
	})
	if err != nil || resp.Error != "" {
		t.Fatalf("txn failed: err=%v resp=%q", err, resp.Error)
	}
	ptr = store.entries["/buckets/b/obj/.versions"].Extended
	for _, k := range []string{"latestVid", "latestEtag", "latestName"} {
		if _, ok := ptr[k]; ok {
			t.Errorf("pointer key %q should be cleared when no versions remain", k)
		}
	}
}

// With descending=false the lowest-named child is chosen (the listing is capped
// at one entry).
func TestObjectTransactionRecomputeAscending(t *testing.T) {
	now := time.Unix(1700000000, 0)
	ver := func(id string) *filer.Entry {
		return &filer.Entry{Attr: filer.Attr{Inode: 10, Mtime: now, Crtime: now, Mode: 0644}, Extended: map[string][]byte{"vid": []byte(id)}}
	}
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/obj/.versions":        {Attr: filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: 0755 | (1 << 31)}, Extended: map[string][]byte{}},
		"/buckets/b/obj/.versions/v1.ver": ver("v1"),
		"/buckets/b/obj/.versions/v2.ver": ver("v2"),
	})

	resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: "/buckets/b/obj",
		Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_RECOMPUTE_LATEST, Directory: "/buckets/b/obj", Name: ".versions",
				Recompute: &filer_pb.Recompute{
					ScanDir:      "/buckets/b/obj/.versions",
					Descending:   false,
					CopyExtended: map[string]string{"latestVid": "vid"},
				}},
		},
	})
	if err != nil || resp.Error != "" {
		t.Fatalf("txn failed: err=%v resp=%q", err, resp.Error)
	}
	if got := string(store.entries["/buckets/b/obj/.versions"].Extended["latestVid"]); got != "v1" {
		t.Fatalf("ascending recompute latestVid = %q, want v1 (lowest)", got)
	}
}

// A batch applies each transaction independently: one failed precondition does
// not abort the others, matching S3 multi-object delete semantics.
func TestObjectTransactionBatchIndependent(t *testing.T) {
	now := time.Unix(1700000000, 0)
	obj := func(inode uint64) *filer.Entry {
		return &filer.Entry{
			Attr:     filer.Attr{Inode: inode, Mtime: now, Crtime: now, Mode: 0644},
			Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("abc")},
		}
	}
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/a": obj(1),
		"/buckets/b/c": obj(3),
	})

	del := func(name string, cond *filer_pb.WriteCondition) *filer_pb.ObjectTransactionRequest {
		return &filer_pb.ObjectTransactionRequest{
			LockKey:   "/buckets/b/" + name,
			Condition: cond,
			Mutations: []*filer_pb.ObjectMutation{
				{Type: filer_pb.ObjectMutation_DELETE, Directory: "/buckets/b", Name: name},
			},
		}
	}

	resp, err := fs.ObjectTransactionBatch(context.Background(), &filer_pb.ObjectTransactionBatchRequest{
		Transactions: []*filer_pb.ObjectTransactionRequest{
			del("a", nil),
			del("c", &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
				{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{`"zzz"`}},
			}}),
		},
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if len(resp.Responses) != 2 {
		t.Fatalf("want 2 responses, got %d", len(resp.Responses))
	}
	if resp.Responses[0].Error != "" {
		t.Errorf("delete a should succeed: %q", resp.Responses[0].Error)
	}
	if resp.Responses[1].ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
		t.Errorf("delete c should fail precondition, got %v", resp.Responses[1].ErrorCode)
	}
	if _, ok := store.entries["/buckets/b/a"]; ok {
		t.Errorf("a should be deleted")
	}
	if _, ok := store.entries["/buckets/b/c"]; !ok {
		t.Errorf("c should survive its failed precondition")
	}
}

// A nil transaction in a batch yields an error response in its slot rather than
// panicking, keeping responses parallel to the requests.
func TestObjectTransactionBatchNilTransaction(t *testing.T) {
	now := time.Unix(1700000000, 0)
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/a": {Attr: filer.Attr{Inode: 1, Mtime: now, Crtime: now, Mode: 0644}},
	})

	resp, err := fs.ObjectTransactionBatch(context.Background(), &filer_pb.ObjectTransactionBatchRequest{
		Transactions: []*filer_pb.ObjectTransactionRequest{
			nil,
			{LockKey: "/buckets/b/a", Mutations: []*filer_pb.ObjectMutation{
				{Type: filer_pb.ObjectMutation_DELETE, Directory: "/buckets/b", Name: "a"},
			}},
		},
	})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if len(resp.Responses) != 2 {
		t.Fatalf("want 2 responses (parallel to requests), got %d", len(resp.Responses))
	}
	if resp.Responses[0].Error == "" {
		t.Errorf("nil transaction should produce an error response")
	}
	if resp.Responses[1].Error != "" {
		t.Errorf("valid transaction should succeed: %q", resp.Responses[1].Error)
	}
	if _, ok := store.entries["/buckets/b/a"]; ok {
		t.Errorf("a should be deleted by the valid transaction")
	}
}

// DELETE and PATCH of an absent entry are no-ops, so a replayed transaction
// does not error.
func TestObjectTransactionIdempotentNoops(t *testing.T) {
	fs, _ := newTxnTestServer(t, nil)

	req := &filer_pb.ObjectTransactionRequest{
		LockKey: "/buckets/b/obj",
		Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_DELETE, Directory: "/buckets/b", Name: "obj"},
			{Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/buckets/b/obj", Name: ".versions",
				SetExtended: map[string][]byte{"latest": []byte("x")}},
		},
	}

	resp, err := fs.ObjectTransaction(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if resp.Error != "" {
		t.Fatalf("no-op mutations should not error: %q", resp.Error)
	}
}

// A patch of an entry beside lock_key holds that entry's lock too, so a writer of
// the entry cannot land between the patch's read and its write.
func TestObjectTransactionPatchLocksThePatchedEntry(t *testing.T) {
	const version = "/buckets/b/obj.versions/v_1"
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{version: {Attr: filer.Attr{Inode: 1, Mode: 0644}}})
	lookups := 0
	store.afterFind = func(p util.FullPath) {
		if p != version {
			return
		}
		lookups++
		if lock, free := fs.entryLockTable.TryAcquireLock("test", version, util.ExclusiveLock); free {
			fs.entryLockTable.ReleaseLock(version, lock)
			t.Error("the entry is patched without its lock")
		}
	}

	resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: "/buckets/b/obj",
		Mutations: []*filer_pb.ObjectMutation{{
			Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/buckets/b/obj.versions", Name: "v_1",
			SetExtended: map[string][]byte{"k": []byte("v")},
		}},
	})

	if err != nil || resp.Error != "" {
		t.Fatalf("txn failed: err=%v resp=%q", err, resp.GetError())
	}
	if got := string(store.entries[version].Extended["k"]); got != "v" || lookups == 0 {
		t.Errorf("k = %q after %d lookups, want v", got, lookups)
	}
}

// RECOMPUTE_LATEST copies the chosen child's size/mtime to the pointer and
// stamps the demote key on the prior latest when the pointer moves.
func TestObjectTransactionRecomputeDemoteAndAttrs(t *testing.T) {
	t0 := time.Unix(1700000000, 0)
	t1 := time.Unix(1700000100, 0)
	mk := func(inode uint64, mt time.Time, size uint64, id string) *filer.Entry {
		return &filer.Entry{
			Attr:     filer.Attr{Inode: inode, Mtime: mt, Crtime: mt, Mode: 0644, FileSize: size},
			Extended: map[string][]byte{"vid": []byte(id)},
		}
	}
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/obj/.versions": {
			Attr:     filer.Attr{Inode: 2, Mtime: t0, Crtime: t0, Mode: 0755 | (1 << 31)},
			Extended: map[string][]byte{"latestName": []byte("v1.ver"), "latestVid": []byte("v1")},
		},
		"/buckets/b/obj/.versions/v1.ver": mk(10, t0, 100, "v1"),
		"/buckets/b/obj/.versions/v2.ver": mk(11, t1, 250, "v2"),
	})

	resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: "/buckets/b/obj",
		Mutations: []*filer_pb.ObjectMutation{{
			Type: filer_pb.ObjectMutation_RECOMPUTE_LATEST, Directory: "/buckets/b/obj", Name: ".versions",
			Recompute: &filer_pb.Recompute{
				ScanDir:      "/buckets/b/obj/.versions",
				Descending:   true,
				CopyExtended: map[string]string{"latestVid": "vid"},
				NameToKey:    "latestName",
				SizeToKey:    "latestSize",
				MtimeToKey:   "latestMtime",
				DemoteKey:    "noncurrentSince",
				DemoteValue:  []byte("999"),
			},
		}},
	})
	if err != nil || resp.Error != "" {
		t.Fatalf("txn failed: err=%v resp=%q", err, resp.Error)
	}

	ptr := store.entries["/buckets/b/obj/.versions"].Extended
	if string(ptr["latestName"]) != "v2.ver" || string(ptr["latestVid"]) != "v2" {
		t.Fatalf("pointer not moved to v2: name=%s vid=%s", ptr["latestName"], ptr["latestVid"])
	}
	if string(ptr["latestSize"]) != "250" {
		t.Errorf("latestSize = %s, want 250", ptr["latestSize"])
	}
	if want := strconv.FormatInt(t1.Unix(), 10); string(ptr["latestMtime"]) != want {
		t.Errorf("latestMtime = %s, want %s", ptr["latestMtime"], want)
	}
	if got := store.entries["/buckets/b/obj/.versions/v1.ver"].Extended["noncurrentSince"]; string(got) != "999" {
		t.Errorf("prior latest v1.ver noncurrentSince = %q, want 999", got)
	}
	if _, ok := store.entries["/buckets/b/obj/.versions/v2.ver"].Extended["noncurrentSince"]; ok {
		t.Errorf("new latest v2.ver should not be demoted")
	}
}

// A versioned add is one transaction: the PUT writes the new version file and
// the RECOMPUTE_LATEST that follows, under the same lock, scans the directory,
// sees it, flips the .versions pointer to it, and demotes the prior latest. This
// is what lets putVersionedObject commit the version and its pointer atomically.
func TestObjectTransactionPutThenRecomputeLatest(t *testing.T) {
	t0 := time.Unix(1700000000, 0)
	t1 := time.Unix(1700000100, 0)
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/obj/.versions": {
			Attr:     filer.Attr{Inode: 2, Mtime: t0, Crtime: t0, Mode: 0755 | (1 << 31)},
			Extended: map[string][]byte{"latestName": []byte("v1.ver"), "latestVid": []byte("v1")},
		},
		"/buckets/b/obj/.versions/v1.ver": {
			Attr:     filer.Attr{Inode: 10, Mtime: t0, Crtime: t0, Mode: 0644, FileSize: 100},
			Extended: map[string][]byte{"vid": []byte("v1")},
		},
	})

	resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: "/buckets/b/obj",
		Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_PUT, Directory: "/buckets/b/obj/.versions", Entry: &filer_pb.Entry{
				Name:       "v2.ver",
				Attributes: &filer_pb.FuseAttributes{Mtime: t1.Unix(), FileMode: 0644, Inode: 11, FileSize: 250},
				Extended:   map[string][]byte{"vid": []byte("v2")},
			}},
			{Type: filer_pb.ObjectMutation_RECOMPUTE_LATEST, Directory: "/buckets/b/obj", Name: ".versions",
				Recompute: &filer_pb.Recompute{
					ScanDir:      "/buckets/b/obj/.versions",
					Descending:   true,
					CopyExtended: map[string]string{"latestVid": "vid"},
					NameToKey:    "latestName",
					DemoteKey:    "noncurrentSince",
					DemoteValue:  []byte("999"),
				}},
		},
	})
	if err != nil || resp.Error != "" {
		t.Fatalf("txn failed: err=%v resp=%q", err, resp.Error)
	}

	if _, ok := store.entries["/buckets/b/obj/.versions/v2.ver"]; !ok {
		t.Fatalf("the PUT should have created the new version")
	}
	ptr := store.entries["/buckets/b/obj/.versions"].Extended
	if string(ptr["latestName"]) != "v2.ver" || string(ptr["latestVid"]) != "v2" {
		t.Fatalf("pointer should flip to the just-PUT version, got name=%s vid=%s", ptr["latestName"], ptr["latestVid"])
	}
	if got := store.entries["/buckets/b/obj/.versions/v1.ver"].Extended["noncurrentSince"]; string(got) != "999" {
		t.Errorf("prior latest v1.ver should be demoted, noncurrentSince=%q want 999", got)
	}
}

// A version-specific delete locks the object (condition_key checks WORM on the
// version), recomputes the pointer excluding the version (repoint-before-delete),
// then deletes it. A legal-hold guard blocks the delete and preserves the entry.
func TestObjectTransactionVersionDeleteWithWorm(t *testing.T) {
	now := time.Unix(1700000000, 0)
	ver := func(inode uint64, ext map[string][]byte) *filer.Entry {
		return &filer.Entry{Attr: filer.Attr{Inode: inode, Mtime: now, Crtime: now, Mode: 0644}, Extended: ext}
	}
	seed := func(latestLocked bool) map[string]*filer.Entry {
		vcExt := map[string][]byte{"vid": []byte("v3")}
		if latestLocked {
			vcExt["legalhold"] = []byte("ON")
		}
		return map[string]*filer.Entry{
			"/buckets/b/obj/.versions": {
				Attr:     filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: 0755 | (1 << 31)},
				Extended: map[string][]byte{"latestName": []byte("v_c"), "latestVid": []byte("v3")},
			},
			"/buckets/b/obj/.versions/v_a": ver(10, map[string][]byte{"vid": []byte("v1")}),
			"/buckets/b/obj/.versions/v_b": ver(11, map[string][]byte{"vid": []byte("v2")}),
			"/buckets/b/obj/.versions/v_c": ver(12, vcExt),
		}
	}
	mkReq := func() *filer_pb.ObjectTransactionRequest {
		return &filer_pb.ObjectTransactionRequest{
			LockKey:      "/buckets/b/obj",
			ConditionKey: "/buckets/b/obj/.versions/v_c",
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
				{Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: "legalhold", ExtValue: "ON"},
			}},
			Mutations: []*filer_pb.ObjectMutation{
				{Type: filer_pb.ObjectMutation_RECOMPUTE_LATEST, Directory: "/buckets/b/obj", Name: ".versions",
					Recompute: &filer_pb.Recompute{ScanDir: "/buckets/b/obj/.versions", Descending: true, ExcludeName: "v_c",
						NameToKey: "latestName", CopyExtended: map[string]string{"latestVid": "vid"}}},
				{Type: filer_pb.ObjectMutation_DELETE, Directory: "/buckets/b/obj/.versions", Name: "v_c"},
			},
		}
	}

	// Legal hold ON: the WORM guard blocks; version and pointer untouched.
	fs, store := newTxnTestServer(t, seed(true))
	resp, err := fs.ObjectTransaction(context.Background(), mkReq())
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
		t.Fatalf("locked version delete should fail precondition, got code=%v err=%q", resp.ErrorCode, resp.Error)
	}
	if _, ok := store.entries["/buckets/b/obj/.versions/v_c"]; !ok {
		t.Errorf("locked version must not be deleted")
	}
	if got := string(store.entries["/buckets/b/obj/.versions"].Extended["latestName"]); got != "v_c" {
		t.Errorf("pointer must be unchanged when delete is blocked, got %s", got)
	}

	// No legal hold: pointer recomputes to v_b (excluding v_c), then v_c is deleted.
	fs, store = newTxnTestServer(t, seed(false))
	resp, err = fs.ObjectTransaction(context.Background(), mkReq())
	if err != nil || resp.Error != "" {
		t.Fatalf("unlocked delete failed: err=%v resp=%q", err, resp.Error)
	}
	if _, ok := store.entries["/buckets/b/obj/.versions/v_c"]; ok {
		t.Errorf("unlocked version should be deleted")
	}
	ptr := store.entries["/buckets/b/obj/.versions"].Extended
	if string(ptr["latestName"]) != "v_b" || string(ptr["latestVid"]) != "v2" {
		t.Errorf("pointer should recompute to v_b/v2, got name=%s vid=%s", ptr["latestName"], ptr["latestVid"])
	}
}

// A version delete holds the lock of the version its WORM guard checks, which an
// update of the version holds from its read to its write: a legal hold read
// before the delete started is written first, and the delete then refuses it.
func TestObjectTransactionVersionDeleteWaitsForVersionUpdate(t *testing.T) {
	now := time.Unix(1700000000, 0)
	const versionPath = "/buckets/b/obj.versions/v_c"
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{
		versionPath: {Attr: filer.Attr{Inode: 12, Mtime: now, Crtime: now, Mode: 0644}, Extended: map[string][]byte{"vid": []byte("v3")}},
	})

	var first atomic.Bool
	var deleteResp *filer_pb.ObjectTransactionResponse
	var call racingCall
	store.afterFind = func(p util.FullPath) {
		if p != versionPath || !first.CompareAndSwap(false, true) {
			return
		}
		call.start(t, func() (err error) {
			deleteResp, err = fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
				LockKey:      "/buckets/b/obj",
				ConditionKey: versionPath,
				Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
					{Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: "legalhold", ExtValue: "ON"},
				}},
				Mutations: []*filer_pb.ObjectMutation{
					{Type: filer_pb.ObjectMutation_DELETE, Directory: "/buckets/b/obj.versions", Name: "v_c"},
				},
			})
			return err
		})
	}

	_, err := fs.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{
		Directory: "/buckets/b/obj.versions",
		Entry: &filer_pb.Entry{
			Name:       "v_c",
			Attributes: &filer_pb.FuseAttributes{Mtime: now.Unix(), Crtime: now.Unix(), FileMode: 0644, Inode: 12},
			Extended:   map[string][]byte{"vid": []byte("v3"), "legalhold": []byte("ON")},
		},
	})
	if err != nil {
		t.Fatalf("UpdateEntry: %v", err)
	}
	if call.landed {
		t.Fatal("the delete finished while an update of its version was in flight")
	}
	call.finish(t)
	if deleteResp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
		t.Fatalf("the delete must check the legal hold written before it, got code=%v err=%q", deleteResp.ErrorCode, deleteResp.Error)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if got := store.entries[versionPath]; got == nil || string(got.Extended["legalhold"]) != "ON" {
		t.Fatalf("the held version must survive, got %v", got)
	}
}

// Deleting the LAST version tears down the emptied .versions/ directory in the
// same transaction (remove_empty_parent on the DELETE), so a fully-drained key
// leaves no residue to re-trigger the read path's self-heal on every GET. A
// remaining child keeps the directory; a replay after the child is already
// gone still tidies it.
func TestObjectTransactionDeleteRemovesEmptyParent(t *testing.T) {
	now := time.Unix(1700000000, 0)
	seed := func(withSibling bool) map[string]*filer.Entry {
		entries := map[string]*filer.Entry{
			"/buckets/b/obj/.versions": {
				Attr:     filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: 0755 | (1 << 31)},
				Extended: map[string][]byte{"latestName": []byte("v_a"), "latestVid": []byte("v1")},
			},
			"/buckets/b/obj/.versions/v_a": {
				Attr:     filer.Attr{Inode: 10, Mtime: now, Crtime: now, Mode: 0644},
				Extended: map[string][]byte{"vid": []byte("v1")},
			},
		}
		if withSibling {
			entries["/buckets/b/obj/.versions/orphan"] = &filer.Entry{
				Attr: filer.Attr{Inode: 11, Mtime: now, Crtime: now, Mode: 0644},
			}
		}
		return entries
	}
	// Mirrors routedDeleteSpecificVersion: repoint excluding the dying version,
	// then delete it and tidy the parent.
	mkReq := func() *filer_pb.ObjectTransactionRequest {
		return &filer_pb.ObjectTransactionRequest{
			LockKey: "/buckets/b/obj",
			Mutations: []*filer_pb.ObjectMutation{
				{Type: filer_pb.ObjectMutation_RECOMPUTE_LATEST, Directory: "/buckets/b/obj", Name: ".versions",
					Recompute: &filer_pb.Recompute{ScanDir: "/buckets/b/obj/.versions", Descending: true, ExcludeName: "v_a",
						NameToKey: "latestName", CopyExtended: map[string]string{"latestVid": "vid"}}},
				{Type: filer_pb.ObjectMutation_DELETE, Directory: "/buckets/b/obj/.versions", Name: "v_a", RemoveEmptyParent: true},
			},
		}
	}

	// Last version: the emptied directory goes with it.
	fs, store := newTxnTestServer(t, seed(false))
	resp, err := fs.ObjectTransaction(context.Background(), mkReq())
	if err != nil || resp.Error != "" {
		t.Fatalf("txn failed: err=%v resp=%q", err, resp.Error)
	}
	if _, ok := store.entries["/buckets/b/obj/.versions/v_a"]; ok {
		t.Errorf("version should be deleted")
	}
	if _, ok := store.entries["/buckets/b/obj/.versions"]; ok {
		t.Errorf(".versions directory emptied by the delete should be removed")
	}

	// A remaining child keeps the directory (non-recursive teardown declines).
	fs, store = newTxnTestServer(t, seed(true))
	resp, err = fs.ObjectTransaction(context.Background(), mkReq())
	if err != nil || resp.Error != "" {
		t.Fatalf("txn failed: err=%v resp=%q", err, resp.Error)
	}
	if _, ok := store.entries["/buckets/b/obj/.versions/orphan"]; !ok {
		t.Errorf("sibling must survive the teardown attempt")
	}
	if _, ok := store.entries["/buckets/b/obj/.versions"]; !ok {
		t.Errorf(".versions directory with a remaining child must not be removed")
	}

	// Replay: the child is already gone, the empty parent is still tidied.
	fs, store = newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/obj/.versions": {
			Attr: filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: 0755 | (1 << 31)},
		},
	})
	resp, err = fs.ObjectTransaction(context.Background(), mkReq())
	if err != nil || resp.Error != "" {
		t.Fatalf("replay txn failed: err=%v resp=%q", err, resp.Error)
	}
	if _, ok := store.entries["/buckets/b/obj/.versions"]; ok {
		t.Errorf("replayed delete should still remove the empty directory")
	}
}

// PATCH_EXTENDED with touch_mtime bumps the entry's Mtime (a metadata-replace
// copy) while merging Extended.
func TestObjectTransactionPatchTouchMtime(t *testing.T) {
	old := time.Unix(1600000000, 0)
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/obj": {
			FullPath: "/buckets/b/obj",
			Attr:     filer.Attr{Inode: 1, Mtime: old, Crtime: old, Mode: 0644},
			Extended: map[string][]byte{"X-Amz-Meta-old": []byte("1")},
		},
	})
	resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: "/buckets/b/obj",
		Mutations: []*filer_pb.ObjectMutation{{
			Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/buckets/b", Name: "obj",
			SetExtended:    map[string][]byte{"X-Amz-Meta-new": []byte("2")},
			DeleteExtended: []string{"X-Amz-Meta-old"},
			TouchMtime:     true,
		}},
	})
	if err != nil || resp.Error != "" {
		t.Fatalf("patch failed: err=%v resp=%q", err, resp.Error)
	}
	e := store.entries["/buckets/b/obj"]
	if !e.Attr.Mtime.After(old) {
		t.Errorf("touch_mtime should bump Mtime past %v, got %v", old, e.Attr.Mtime)
	}
	if _, ok := e.Extended["X-Amz-Meta-old"]; ok {
		t.Errorf("old meta should be deleted")
	}
	if string(e.Extended["X-Amz-Meta-new"]) != "2" {
		t.Errorf("new meta not set: %v", e.Extended)
	}
}

// withRing attaches a Dlm whose ring contains exactly the given servers and sets
// the filer's own host, so route_key resolution in ObjectTransaction is decided
// by who owns the single-server ring.
func withRing(fs *FilerServer, self pb.ServerAddress, servers ...pb.ServerAddress) {
	dlm := lock_manager.NewDistributedLockManager(self)
	dlm.LockRing.SetSnapshot(servers, 1)
	fs.filer.Dlm = dlm
	fs.option.Host = self
}

// When this filer owns route_key, the transaction applies locally rather than
// forwarding to itself.
func TestObjectTransactionRouteKeyOwnerAppliesLocally(t *testing.T) {
	self := pb.ServerAddress("localhost:1")
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/obj": {FullPath: "/buckets/b/obj", Attr: filer.Attr{Inode: 1, Mode: 0644}},
	})
	withRing(fs, self, self)

	resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey:  "/buckets/b/obj",
		RouteKey: "s3.object.write:/buckets/b/obj",
		Mutations: []*filer_pb.ObjectMutation{{
			Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/buckets/b", Name: "obj",
			SetExtended: map[string][]byte{"X-Amz-Meta-k": []byte("v")},
		}},
	})
	if err != nil || resp.Error != "" {
		t.Fatalf("txn failed: err=%v resp=%q", err, resp.Error)
	}
	if string(store.entries["/buckets/b/obj"].Extended["X-Amz-Meta-k"]) != "v" {
		t.Errorf("mutation should have applied locally: %v", store.entries["/buckets/b/obj"].Extended)
	}
}

// A forwarded transaction (is_moved over a ring member's connection) on a
// filer whose ring names a different owner is refused, neither applied under
// this filer's lock nor forwarded again, so two filers that disagree on the
// owner during a ring change can neither both apply it nor loop.
func TestObjectTransactionIsMovedRefusedByNonOwner(t *testing.T) {
	self := pb.ServerAddress("localhost:1")
	other := pb.ServerAddress("localhost:2")
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/obj": {FullPath: "/buckets/b/obj", Attr: filer.Attr{Inode: 1, Mode: 0644}},
	})
	withRing(fs, self, other) // ring owner is "other", not self

	_, err := fs.ObjectTransaction(ringPeerCtx(), &filer_pb.ObjectTransactionRequest{
		LockKey:  "/buckets/b/obj",
		RouteKey: "s3.object.write:/buckets/b/obj",
		IsMoved:  true,
		Mutations: []*filer_pb.ObjectMutation{{
			Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/buckets/b", Name: "obj",
			SetExtended: map[string][]byte{"X-Amz-Meta-k": []byte("v")},
		}},
	})
	if !filer_pb.IsNotWriteOwner(err) {
		t.Fatalf("a forwarded txn on a non-owner must be refused as not the write owner, got err=%v", err)
	}
	if _, set := store.entries["/buckets/b/obj"].Extended["X-Amz-Meta-k"]; set {
		t.Errorf("a refused txn must not apply: %v", store.entries["/buckets/b/obj"].Extended)
	}
}

// End-to-end forward hop: a non-owner filer dials the ring owner and the owner
// applies the transaction.
func TestObjectTransactionForwardsToOwner(t *testing.T) {
	owner, ownerStore := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/obj": {FullPath: "/buckets/b/obj", Attr: filer.Attr{Inode: 1, Mode: 0644}},
	})

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	// Pin the grpc port to the real listener (ToGrpcAddress otherwise adds the
	// +10000 convention, which dials nothing).
	port := lis.Addr().(*net.TCPAddr).Port
	ownerAddr := pb.NewServerAddressWithGrpcPort(lis.Addr().String(), port)
	sender := pb.ServerAddress("127.0.0.1:1") // bogus: nothing listens here

	withRing(owner, ownerAddr, ownerAddr)
	owner.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())

	srv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(srv, owner)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	self, selfStore := newTxnTestServer(t, nil)
	withRing(self, sender, ownerAddr) // ring owner is the real owner; self forwards
	self.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := self.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{
		LockKey:  "/buckets/b/obj",
		RouteKey: "s3.object.write:/buckets/b/obj",
		Mutations: []*filer_pb.ObjectMutation{{
			Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/buckets/b", Name: "obj",
			SetExtended: map[string][]byte{"X-Amz-Meta-k": []byte("v")},
		}},
	})
	if err != nil || resp.Error != "" {
		t.Fatalf("forwarded txn failed: err=%v resp=%q", err, resp.Error)
	}
	if resp.LogTsNs == 0 {
		t.Errorf("forwarded txn should carry the owner's log_ts_ns")
	}
	if string(ownerStore.entries["/buckets/b/obj"].Extended["X-Amz-Meta-k"]) != "v" {
		t.Errorf("owner should have applied the forwarded mutation: %v", ownerStore.entries["/buckets/b/obj"].Extended)
	}
	if _, ok := selfStore.entries["/buckets/b/obj"]; ok {
		t.Errorf("non-owner must forward, not apply locally")
	}
}

// A failover replay carries the same request_id. Under the path lock the owner
// replays the recorded outcome instead of re-applying the mutations over a
// newer entry.
func TestObjectTransactionRequestIdDedupesReplay(t *testing.T) {
	now := time.Unix(1700000000, 0)
	fs, store := newTxnTestServer(t, nil)

	put := func(etag string) *filer_pb.ObjectMutation {
		return &filer_pb.ObjectMutation{
			Type:      filer_pb.ObjectMutation_PUT,
			Directory: "/buckets/bkt",
			Entry: &filer_pb.Entry{
				Name:       "obj",
				Attributes: &filer_pb.FuseAttributes{Mtime: now.Unix(), FileMode: 0644, Inode: 1},
				Extended:   map[string][]byte{"etag": []byte(etag)},
			},
		}
	}
	txn := func(requestID, etag string) *filer_pb.ObjectTransactionRequest {
		return &filer_pb.ObjectTransactionRequest{
			LockKey:   "/buckets/bkt/obj",
			RequestId: requestID,
			Mutations: []*filer_pb.ObjectMutation{put(etag)},
		}
	}

	respA, err := fs.ObjectTransaction(context.Background(), txn("req-a", "A"))
	if err != nil || respA.Error != "" {
		t.Fatalf("first put: err=%v resp=%q", err, respA.Error)
	}

	// a newer writer lands the same path
	respB, err := fs.ObjectTransaction(context.Background(), txn("req-b", "B"))
	if err != nil || respB.Error != "" {
		t.Fatalf("second put: err=%v resp=%q", err, respB.Error)
	}

	// the replayed request replays A's outcome; the stored entry stays B
	respReplay, err := fs.ObjectTransaction(context.Background(), txn("req-a", "A"))
	if err != nil || respReplay.Error != "" {
		t.Fatalf("replayed put: err=%v resp=%q", err, respReplay.Error)
	}
	entry := store.entries["/buckets/bkt/obj"]
	if entry == nil {
		t.Fatal("entry missing after replay")
	}
	if got := string(entry.Extended["etag"]); got != "B" {
		t.Fatalf("replayed transaction re-applied the stale entry: etag = %q, want B", got)
	}
}

// A recorded application-level failure replays to the retried request even
// after the world changes enough for the condition to pass, and its mutation
// still does not run.
func TestObjectTransactionRequestIdReplaysRecordedError(t *testing.T) {
	now := time.Unix(1700000000, 0)
	fs, store := newTxnTestServer(t, nil)

	req := &filer_pb.ObjectTransactionRequest{
		LockKey:   "/buckets/bkt/obj",
		RequestId: "req-fail",
		Condition: &filer_pb.WriteCondition{
			Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_EXISTS}},
		},
		Mutations: []*filer_pb.ObjectMutation{{
			Type:      filer_pb.ObjectMutation_PUT,
			Directory: "/buckets/bkt",
			Entry: &filer_pb.Entry{
				Name:       "obj",
				Attributes: &filer_pb.FuseAttributes{Mtime: now.Unix(), FileMode: 0644, Inode: 1},
				Extended:   map[string][]byte{"etag": []byte("stale")},
			},
		}},
	}

	resp, err := fs.ObjectTransaction(context.Background(), req)
	if err != nil || resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
		t.Fatalf("precondition: err=%v code=%v", err, resp.GetErrorCode())
	}

	// another writer lands the object the precondition wanted
	other := &filer_pb.ObjectTransactionRequest{
		LockKey:   "/buckets/bkt/obj",
		RequestId: "req-other",
		Mutations: []*filer_pb.ObjectMutation{{
			Type:      filer_pb.ObjectMutation_PUT,
			Directory: "/buckets/bkt",
			Entry: &filer_pb.Entry{
				Name:       "obj",
				Attributes: &filer_pb.FuseAttributes{Mtime: now.Unix(), FileMode: 0644, Inode: 2},
				Extended:   map[string][]byte{"etag": []byte("live")},
			},
		}},
	}
	respOther, err := fs.ObjectTransaction(context.Background(), other)
	if err != nil || respOther.Error != "" {
		t.Fatalf("other put: err=%v resp=%q", err, respOther.Error)
	}

	// the retry replays the recorded failure instead of re-evaluating and
	// overwriting the live entry
	resp2, err := fs.ObjectTransaction(context.Background(), req)
	if err != nil || resp2.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
		t.Fatalf("replayed precondition: err=%v code=%v", err, resp2.GetErrorCode())
	}
	if got := string(store.entries["/buckets/bkt/obj"].Extended["etag"]); got != "live" {
		t.Fatalf("replayed transaction overwrote the live entry: etag = %q", got)
	}
}

// At capacity the cache drops new recordings rather than evicting a live
// outcome a replay may still need.
func TestObjectTransactionReplayCacheDropsNewAtCap(t *testing.T) {
	fs, _ := newTxnTestServer(t, nil)
	path := util.FullPath("/buckets/bkt/obj")
	resp := &filer_pb.ObjectTransactionResponse{}

	for i := 0; i < recentObjectTxnSweepCap; i++ {
		fs.rememberObjectTxn(fmt.Sprintf("req-%d", i), path, resp)
	}
	fs.rememberObjectTxn("req-overflow", path, resp)

	if _, found := fs.recentObjectTxn("req-0", path); !found {
		t.Fatal("a live record was evicted to admit a new one")
	}
	if _, found := fs.recentObjectTxn("req-overflow", path); found {
		t.Fatal("overflow record was recorded instead of dropped")
	}
	if len(fs.recentObjectTxns) > recentObjectTxnSweepCap {
		t.Fatalf("cache exceeded cap: %d", len(fs.recentObjectTxns))
	}
}

// A suspended-versioning conditional write falls back to the latest version
// under the transaction lock: a real latest satisfies existence checks, and a
// delete marker reads as absent.
func TestObjectTransactionConditionFallbackResolvesLatestPointer(t *testing.T) {
	now := time.Unix(1700000000, 0)
	seed := func(latestName, marker string) map[string]*filer.Entry {
		entries := map[string]*filer.Entry{
			"/buckets/bkt/obj/.versions": {
				Attr:     filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: 0755},
				Extended: map[string][]byte{s3_constants.ExtLatestVersionFileNameKey: []byte(latestName)},
			},
		}
		ext := map[string][]byte{s3_constants.ExtETagKey: []byte("abc")}
		if marker != "" {
			ext[s3_constants.ExtDeleteMarkerKey] = []byte(marker)
		}
		entries["/buckets/bkt/obj/.versions/"+latestName] = &filer.Entry{
			Attr:     filer.Attr{Inode: 3, Mtime: now, Crtime: now, Mode: 0644},
			Extended: ext,
		}
		return entries
	}
	req := func() *filer_pb.ObjectTransactionRequest {
		return &filer_pb.ObjectTransactionRequest{
			LockKey:         "/buckets/bkt/obj",
			ConditionAltKey: "/buckets/bkt/obj/.versions",
			Condition: &filer_pb.WriteCondition{
				Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}},
			},
			Mutations: []*filer_pb.ObjectMutation{{
				Type:      filer_pb.ObjectMutation_PUT,
				Directory: "/buckets/bkt",
				Entry:     &filer_pb.Entry{Name: "obj", Attributes: &filer_pb.FuseAttributes{Mtime: now.Unix(), FileMode: 0644, Inode: 9}},
			}},
		}
	}

	fs, store := newTxnTestServer(t, seed("v_live", ""))
	resp, err := fs.ObjectTransaction(context.Background(), req())
	if err != nil || resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
		t.Fatalf("latest version present: err=%v code=%v, want precondition failed", err, resp.GetErrorCode())
	}

	fs, store = newTxnTestServer(t, seed("v_gone", "true"))
	resp, err = fs.ObjectTransaction(context.Background(), req())
	if err != nil || resp.Error != "" {
		t.Fatalf("delete-marker latest: err=%v resp=%q, want applied", err, resp.Error)
	}
	if store.entries["/buckets/bkt/obj"] == nil {
		t.Fatal("mutation did not apply over a delete-marker latest")
	}
}

// A bare directory at the object path — left over when /bkt/obj/child was
// created — is not the object, so the condition must fall back to the
// .versions resolution instead of counting the directory as an existing key.
func TestObjectTransactionConditionIgnoresDirectory(t *testing.T) {
	now := time.Unix(1700000000, 0)
	seed := func(marker string) map[string]*filer.Entry {
		return map[string]*filer.Entry{
			"/buckets/bkt/obj": {
				Attr: filer.Attr{Inode: 1, Mtime: now, Crtime: now, Mode: 0755 | os.ModeDir},
			},
			"/buckets/bkt/obj/.versions": {
				Attr:     filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: 0755},
				Extended: map[string][]byte{s3_constants.ExtLatestVersionFileNameKey: []byte("v1")},
			},
			"/buckets/bkt/obj/.versions/v1": {
				Attr:     filer.Attr{Inode: 3, Mtime: now, Crtime: now, Mode: 0644},
				Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("abc"), s3_constants.ExtDeleteMarkerKey: []byte(marker)},
			},
		}
	}
	req := &filer_pb.ObjectTransactionRequest{
		LockKey:         "/buckets/bkt/obj",
		ConditionAltKey: "/buckets/bkt/obj/.versions",
		Condition: &filer_pb.WriteCondition{
			Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}},
		},
		Mutations: []*filer_pb.ObjectMutation{{
			Type:      filer_pb.ObjectMutation_PUT,
			Directory: "/buckets/bkt",
			Entry:     &filer_pb.Entry{Name: "obj", Attributes: &filer_pb.FuseAttributes{Mtime: now.Unix(), FileMode: 0644, Inode: 9}},
		}},
	}

	fs, _ := newTxnTestServer(t, seed("true"))
	resp, err := fs.ObjectTransaction(context.Background(), req)
	if err != nil {
		t.Fatalf("directory at key with delete-marker latest: %v", err)
	}
	// The condition must pass so the write reaches the type-conflict path;
	// the directory itself rejects the PUT, which is the caller's business.
	if resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED {
		t.Fatalf("condition must not fail on a bare directory: resp=%q", resp.Error)
	}
	if !strings.Contains(resp.Error, "is a directory") {
		t.Fatalf("want the dir/file type-conflict error, got %q", resp.Error)
	}

	fs, _ = newTxnTestServer(t, seed(""))
	resp, err = fs.ObjectTransaction(context.Background(), req)
	if err != nil || resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
		t.Fatalf("directory at key with live latest: err=%v code=%v, want precondition failed", err, resp.GetErrorCode())
	}
}

// A suspended-versioning write clears the latest-version pointer and leaves
// the null object at the regular path as current. The prefer-alt condition
// must keep resolving against that object, not reject on the empty pointer.
func TestObjectTransactionConditionPreferAltHonorsNullIsLatest(t *testing.T) {
	now := time.Unix(1700000000, 0)
	seed := map[string]*filer.Entry{
		"/buckets/bkt/obj": {
			Attr:     filer.Attr{Inode: 1, Mtime: now, Crtime: now, Mode: 0644},
			Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("nulletag")},
		},
		"/buckets/bkt/obj/.versions": {
			Attr:     filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: 0755},
			Extended: map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")},
		},
	}
	req := &filer_pb.ObjectTransactionRequest{
		LockKey:            "/buckets/bkt/obj",
		ConditionAltKey:    "/buckets/bkt/obj/.versions",
		ConditionPreferAlt: true,
		Condition: &filer_pb.WriteCondition{
			Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{`"nulletag"`}}},
		},
		Mutations: []*filer_pb.ObjectMutation{{
			Type:      filer_pb.ObjectMutation_PUT,
			Directory: "/buckets/bkt",
			Entry:     &filer_pb.Entry{Name: "obj", Attributes: &filer_pb.FuseAttributes{Mtime: now.Unix(), FileMode: 0644, Inode: 9}},
		}},
	}

	fs, store := newTxnTestServer(t, seed)
	resp, err := fs.ObjectTransaction(context.Background(), req)
	if err != nil || resp.Error != "" {
		t.Fatalf("null-is-latest: err=%v resp=%q, want applied", err, resp.Error)
	}
	if store.entries["/buckets/bkt/obj"] == nil {
		t.Fatal("mutation did not apply over a null-is-latest .versions")
	}
}

// A .versions directory from before the null-is-latest stamp has neither the
// stamp nor a pointer. S3 reads answer with the null object then, so the
// condition holds for it too; without a null object nothing tells what is current.
// A pointer that names no file of the directory is as none.
func TestObjectTransactionConditionPreferAltWithoutAPointer(t *testing.T) {
	now := time.Unix(1700000000, 0)
	for _, tc := range []struct {
		pointer string
		hasNull bool
	}{{"", true}, {"", false}, {"v_1/", true}, {"v_1/", false}} {
		hasNull := tc.hasNull
		seed := map[string]*filer.Entry{
			"/buckets/bkt/obj.versions": {Attr: filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: os.ModeDir | 0755}},
		}
		if tc.pointer != "" {
			seed["/buckets/bkt/obj.versions"].Extended = map[string][]byte{s3_constants.ExtLatestVersionFileNameKey: []byte(tc.pointer)}
			seed["/buckets/bkt/obj.versions/v_1"] = &filer.Entry{Attr: filer.Attr{Inode: 3, Mtime: now.Add(-time.Hour), Crtime: now, Mode: 0644}}
		}
		if hasNull {
			seed["/buckets/bkt/obj"] = &filer.Entry{
				Attr:     filer.Attr{Inode: 1, Mtime: now, Crtime: now, Mode: 0644},
				Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("nulletag")},
			}
		}
		fs, store := newTxnTestServer(t, seed)
		resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
			LockKey:            "/buckets/bkt/obj",
			ConditionAltKey:    "/buckets/bkt/obj.versions",
			ConditionPreferAlt: true,
			Condition: &filer_pb.WriteCondition{
				Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{`"nulletag"`}}},
			},
			Mutations: []*filer_pb.ObjectMutation{{
				Type:      filer_pb.ObjectMutation_PUT,
				Directory: "/buckets/bkt",
				Entry:     &filer_pb.Entry{Name: "obj", Attributes: &filer_pb.FuseAttributes{Mtime: now.Unix(), FileMode: 0644, Inode: 9}},
			}},
		})
		stored := store.entries["/buckets/bkt/obj"]
		switch {
		case hasNull && (err != nil || resp.Error != "" || resp.ErrorCode != filer_pb.FilerError_OK || len(stored.Extended) != 0):
			t.Errorf("pointer %q with a null object: resp = %v, err = %v, stored %+v, want it replaced", tc.pointer, resp, err, stored)
		case !hasNull && (err == nil || stored != nil):
			t.Errorf("pointer %q without a null object: resp = %v, err = %v, stored %+v, want an error", tc.pointer, resp, err, stored)
		}
	}
}

// A committed transaction returns the log position stamped under its lock,
// ordered after an earlier write to the same path; a refused one returns 0.
func TestObjectTransactionLogTsNs(t *testing.T) {
	now := time.Unix(1700000000, 0)
	fs, _ := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/obj": {
			Attr:     filer.Attr{Inode: 1, Mtime: now, Crtime: now, Mode: 0644},
			Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("abc")},
		},
	})
	ctx := context.Background()

	upd, err := fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
		Directory: "/buckets/b",
		Entry: &filer_pb.Entry{
			Name:       "obj",
			Attributes: &filer_pb.FuseAttributes{Mtime: now.Unix() + 5, FileMode: 0644, Inode: 1},
			Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("abc")},
		},
	})
	if err != nil {
		t.Fatalf("UpdateEntry: %v", err)
	}
	if upd.LogTsNs == 0 {
		t.Fatal("UpdateEntry returned no log_ts_ns")
	}

	txn := func(etag, mutationEtag string) *filer_pb.ObjectTransactionRequest {
		m := &filer_pb.ObjectMutation{
			Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/buckets/b", Name: "obj",
			SetExtended: map[string][]byte{"X-Amz-Meta-k": []byte("v")},
		}
		if mutationEtag != "" {
			m.Condition = one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{mutationEtag}})
		}
		return &filer_pb.ObjectTransactionRequest{
			LockKey:   "/buckets/b/obj",
			Condition: one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{etag}}),
			Mutations: []*filer_pb.ObjectMutation{m},
		}
	}

	resp, err := fs.ObjectTransaction(ctx, txn(`"abc"`, ""))
	if err != nil || resp.Error != "" {
		t.Fatalf("conditional txn: err=%v resp=%q", err, resp.GetError())
	}
	if resp.LogTsNs <= upd.LogTsNs {
		t.Fatalf("txn log_ts_ns %d not after the preceding update's %d", resp.LogTsNs, upd.LogTsNs)
	}

	refused, err := fs.ObjectTransaction(ctx, txn(`"zzz"`, ""))
	if err != nil {
		t.Fatalf("refused txn: %v", err)
	}
	if refused.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED || refused.LogTsNs != 0 {
		t.Fatalf("refused txn: code %v log_ts_ns %d, want PRECONDITION_FAILED and 0", refused.ErrorCode, refused.LogTsNs)
	}

	refused, err = fs.ObjectTransaction(ctx, txn(`"abc"`, `"zzz"`))
	if err != nil {
		t.Fatalf("refused mutation: %v", err)
	}
	if refused.FailedMutation == nil || refused.LogTsNs != 0 {
		t.Fatalf("refused mutation: failed_mutation %v log_ts_ns %d, want set and 0", refused.FailedMutation, refused.LogTsNs)
	}
}

// With the wall clock behind stamps already issued, each transaction's stamp
// still follows its own event and the previous transaction's stamp.
func TestObjectTransactionLogTsNsClockBehind(t *testing.T) {
	now := time.Unix(1700000000, 0)
	fs, store := newTxnTestServer(t, map[string]*filer.Entry{
		"/buckets/b/obj": {Attr: filer.Attr{Inode: 1, Mtime: now, Crtime: now, Mode: 0644}},
	})
	prev := time.Now().Add(time.Hour).UnixNano()
	fs.filer.LocalDeliveredThroughTsNs(prev)

	for i := 0; i < 2; i++ {
		resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
			LockKey: "/buckets/b/obj",
			Mutations: []*filer_pb.ObjectMutation{{
				Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/buckets/b", Name: "obj",
				SetExtended: map[string][]byte{"X-Amz-Meta-k": []byte(strconv.Itoa(i))},
			}},
		})
		if err != nil || resp.Error != "" {
			t.Fatalf("txn %d: err=%v resp=%q", i, err, resp.GetError())
		}
		event := store.entries["/buckets/b/obj"].CommitTsNs
		if event <= prev || resp.LogTsNs <= event {
			t.Fatalf("txn %d: previous %d, event %d, log_ts_ns %d; want increasing", i, prev, event, resp.LogTsNs)
		}
		prev = resp.LogTsNs
	}
}

// stepMetaLogClockBack leaves the wall clock d behind the filer's log history,
// as after a backwards clock step: an issued claim ahead of now is a floor the
// log's stamps must stay above.
func stepMetaLogClockBack(f *filer.Filer, d time.Duration) int64 {
	ahead := time.Now().Add(d).UnixNano()
	f.LocalDeliveredThroughTsNs(ahead)
	return ahead
}

// CreateEntry and UpdateEntry fence before their write: with the wall clock
// behind the log, each fence is above the previous write's event on the key
// and below its own.
func TestCreateUpdateEntryLogTsNsAcrossClockStep(t *testing.T) {
	fs, _ := newTxnTestServer(t, nil)
	entry := func(mtime int64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "obj", Attributes: &filer_pb.FuseAttributes{Mtime: mtime, FileMode: 0644, Inode: 1}}
	}

	floor := stepMetaLogClockBack(fs.filer, time.Hour)
	created, err := fs.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: "/buckets/bkt", Entry: entry(1700000000)})
	if err != nil || created.Error != "" {
		t.Fatalf("CreateEntry: err=%v resp=%q", err, created.GetError())
	}
	createEv := created.MetadataEvent
	if createEv == nil {
		t.Fatal("CreateEntry logged no event")
	}
	if created.LogTsNs <= floor || created.LogTsNs >= createEv.TsNs {
		t.Fatalf("CreateEntry log_ts_ns %d not between the log floor %d and its event %d", created.LogTsNs, floor, createEv.TsNs)
	}

	stepMetaLogClockBack(fs.filer, 2*time.Hour)
	updated, err := fs.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: "/buckets/bkt", Entry: entry(1700000005)})
	if err != nil {
		t.Fatalf("UpdateEntry: %v", err)
	}
	updateEv := updated.MetadataEvent
	if updateEv == nil {
		t.Fatal("UpdateEntry logged no event")
	}
	if updated.LogTsNs <= createEv.TsNs || updated.LogTsNs >= updateEv.TsNs {
		t.Fatalf("UpdateEntry log_ts_ns %d not between the create's event %d and its own %d", updated.LogTsNs, createEv.TsNs, updateEv.TsNs)
	}
}

// A lookup's fence covers every event the returned entry reflects, also with
// the wall clock behind the log, for found and missing entries alike.
func TestLookupFenceAcrossClockStep(t *testing.T) {
	fs, _ := newTxnTestServer(t, nil)
	stepMetaLogClockBack(fs.filer, time.Hour)
	created, err := fs.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
		Directory: "/buckets/bkt",
		Entry:     &filer_pb.Entry{Name: "obj", Attributes: &filer_pb.FuseAttributes{Mtime: 1700000000, FileMode: 0644, Inode: 1}},
	})
	if err != nil || created.Error != "" || created.MetadataEvent == nil {
		t.Fatalf("CreateEntry: err=%v resp=%q event=%v", err, created.GetError(), created.GetMetadataEvent())
	}
	createTsNs := created.MetadataEvent.TsNs

	found, err := fs.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/bkt", Name: "obj"})
	if err != nil {
		t.Fatalf("LookupDirectoryEntry: %v", err)
	}
	if found.LogTsNs < createTsNs {
		t.Fatalf("lookup fence %d below the create event %d its entry reflects", found.LogTsNs, createTsNs)
	}

	missing, err := fs.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/bkt", Name: "gone"})
	if err != filer_pb.ErrNotFound {
		t.Fatalf("missing lookup: %v", err)
	}
	if missing.LogTsNs < createTsNs {
		t.Fatalf("missing lookup fence %d below the latest event %d", missing.LogTsNs, createTsNs)
	}

	batch, err := fs.LookupDirectoryEntries(context.Background(), &filer_pb.LookupDirectoryEntriesRequest{
		Requests: []*filer_pb.LookupDirectoryEntryRequest{{Directory: "/buckets/bkt", Name: "obj"}},
	})
	if err != nil || len(batch.Results) != 1 || !batch.Results[0].Found {
		t.Fatalf("LookupDirectoryEntries: err=%v resp=%v", err, batch)
	}
	if batch.Results[0].LogTsNs < createTsNs {
		t.Fatalf("batch lookup fence %d below the create event %d its entry reflects", batch.Results[0].LogTsNs, createTsNs)
	}
}

// Multipart completion transfers the selected part's chunks to the object.
// Only superseded attempts of the requested parts go on the deletion queue,
// and only once removing the children has succeeded under the object's lock.
func TestObjectTransactionMultipartPartsCleanup(t *testing.T) {
	const dir = "/buckets/b/.uploads/u1"
	events := &captureQueue{}
	swapNotificationQueue(t, events)
	for _, tc := range []struct {
		name            string
		failList        bool
		failParent      bool
		wantErr         bool
		wantDirSurvives bool
		wantChildren    bool
		wantQueued      bool
		wantParentEvent bool
	}{
		{name: "success", wantQueued: true, wantParentEvent: true},
		{name: "list_failure", failList: true, wantErr: true, wantDirSurvives: true, wantChildren: true},
		{name: "parent_delete_failure", failParent: true, wantErr: true, wantDirSurvives: true, wantQueued: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := len(events.snapshot())
			fs, store := newTxnTestServer(t, map[string]*filer.Entry{dir: newDirectoryEntry(dir, 1)})
			for i, name := range []string{"0001_old.part", "0001_live.part", "0001_keep.part", "0002_unrequested.part"} {
				entry := newFileEntry(dir+"/"+name, uint64(i+2))
				entry.Chunks = []*filer_pb.FileChunk{{FileId: fmt.Sprintf("3,%02d637037d6", i+1), Size: 11}}
				store.entries[string(entry.FullPath)] = entry
			}
			if err := fs.filer.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: dir + "/0001_keep", DisableChunkDeletion: true}); err != nil {
				t.Fatal(err)
			}
			if tc.failList {
				store.listErr = fmt.Errorf("list failed")
			}
			if tc.failParent {
				store.deleteErr = fmt.Errorf("directory delete failed")
			}
			resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
				LockKey: "/buckets/b/obj",
				Mutations: []*filer_pb.ObjectMutation{{
					Type:           filer_pb.ObjectMutation_DELETE,
					Directory:      "/buckets/b/.uploads",
					Name:           "u1",
					IsRecursive:    true,
					MultipartParts: []string{"0001_live.part"},
				}},
			})
			if err != nil || (resp.Error != "") != tc.wantErr || (store.entries[dir] != nil) != tc.wantDirSurvives || (store.entries[dir+"/0001_old.part"] != nil) != tc.wantChildren {
				t.Fatalf("%s: removal = %v, %v (dir=%v child=%v)", tc.name, resp, err, store.entries[dir] != nil, store.entries[dir+"/0001_old.part"] != nil)
			}
			seenOld := false
			seenParent := false
			for _, e := range events.snapshot()[before:] {
				if e.key == dir+"/0001_old.part" {
					seenOld = true
					if e.notification.DeleteChunks != tc.wantQueued {
						t.Errorf("old attempt delete data = %v, want %v", e.notification.DeleteChunks, tc.wantQueued)
					}
				}
				if e.key == dir+"/0002_unrequested.part" && e.notification.DeleteChunks {
					t.Errorf("unrequested part must not delete chunks in upload removal")
				}
				if e.key == dir {
					seenParent = true
					if !seenOld {
						t.Error("parent delete overtook the old attempt")
					}
				}
			}
			if seenOld != tc.wantQueued {
				t.Errorf("seenOld = %v, want %v", seenOld, tc.wantQueued)
			}
			if seenParent != tc.wantParentEvent {
				t.Errorf("seenParent = %v, want %v", seenParent, tc.wantParentEvent)
			}
			var queued []string
			fs.filer.FileIdDeletionQueue.Consume(func(ids []string) { queued = append(queued, ids...) })
			if !tc.wantQueued && len(queued) != 0 {
				t.Errorf("queued %v while children survived", queued)
			}
			if tc.wantQueued && (len(queued) != 1 || queued[0] != "3,01637037d6") {
				t.Errorf("queued %v, want [3,01637037d6]", queued)
			}
		})
	}

	for _, names := range [][]string{{"bad"}, {"0001_a.part", "1_b.part"}} {
		fs, store := newTxnTestServer(t, map[string]*filer.Entry{
			dir:                  newDirectoryEntry(dir, 1),
			dir + "/0001_a.part": newFileEntry(dir+"/0001_a.part", 2),
		})
		resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
			LockKey: "/buckets/b/obj",
			Mutations: []*filer_pb.ObjectMutation{{
				Type:           filer_pb.ObjectMutation_DELETE,
				Directory:      "/buckets/b/.uploads",
				Name:           "u1",
				IsRecursive:    true,
				MultipartParts: names,
			}},
		})
		if err != nil || resp.Error == "" || store.entries[dir] == nil || store.entries[dir+"/0001_a.part"] == nil {
			t.Fatalf("invalid selection %v = %v, %v; want error with upload preserved", names, resp, err)
		}
	}
}

func TestObjectTransactionPendingMultipartCompletion(t *testing.T) {
	const bucket = "/buckets/bkt"
	const uploads = bucket + "/.uploads"
	const dir = uploads + "/u1"
	const obj = bucket + "/obj"
	const versions = obj + ".versions"
	for _, partial := range []bool{false, true} {
		fs, store := newTxnTestServer(t, map[string]*filer.Entry{bucket: newDirectoryEntry(bucket, 1), uploads: newDirectoryEntry(uploads, 2), dir: newDirectoryEntry(dir, 3)})
		store.entries[dir].Extended = map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte("obj")}
		commit := func(i int) *filer_pb.ObjectTransactionRequest {
			name := fmt.Sprintf("0001_%d.part", i)
			e := newFileEntry(dir+"/"+name, uint64(i+4))
			e.Chunks = []*filer_pb.FileChunk{{FileId: fmt.Sprintf("3,%02d637037d6", i), Size: 11}}
			store.entries[string(e.FullPath)] = e
			return &filer_pb.ObjectTransactionRequest{LockKey: obj, Mutations: []*filer_pb.ObjectMutation{{
				Type: filer_pb.ObjectMutation_PUT, Directory: versions, Entry: &filer_pb.Entry{Name: fmt.Sprintf("v_%d", i), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 11}, Chunks: e.Chunks, Extended: map[string][]byte{s3_constants.SeaweedFSUploadId: []byte("u1")}}, ConditionKey: dir, Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_EXISTS}}}},
				{Type: filer_pb.ObjectMutation_DELETE, Directory: uploads, Name: "u1", IsRecursive: true, MultipartParts: []string{name}},
			}}
		}
		// The second attempt only arrives after the first selection.
		first, second := commit(1), commit(2)
		initialTsNs := fs.filer.LogFenceTsNs()
		store.entries[dir].CommitTsNs = initialTsNs
		if partial {
			store.listErr = fmt.Errorf("list failed")
		}
		ctx := context.Background()
		r, err := fs.ObjectTransaction(ctx, first)
		if err != nil || (r.Error != "") != partial || store.entries[versions+"/v_1"] == nil {
			t.Fatalf("first completion: %v %v", r, err)
		}
		store.listErr = nil
		if partial {
			// The reservation update must advance CommitTsNs so a stale replay
			// of upload creation cannot erase ExtMultipartCommitTarget.
			if store.entries[dir].CommitTsNs <= initialTsNs {
				t.Fatalf("reservation CommitTsNs = %d, want > %d", store.entries[dir].CommitTsNs, initialTsNs)
			}
			staleCreate := newDirectoryEntry(dir, 3)
			staleCreate.Extended = map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte("obj")}
			if err := fs.filer.Replay(&filer_pb.SubscribeMetadataResponse{
				Directory:         uploads,
				EventNotification: &filer_pb.EventNotification{NewEntry: staleCreate.ToProtoEntry(), NewParentPath: uploads},
				TsNs:              initialTsNs,
			}); err != nil {
				t.Fatalf("stale replay: %v", err)
			}
			if got := string(store.entries[dir].Extended[s3_constants.ExtMultipartCommitTarget]); got != "v_1" {
				t.Fatalf("stale replay clobbered ExtMultipartCommitTarget: got %q, want v_1", got)
			}
		} else {
			// An in-flight part write creates a bare parent before its gateway recheck.
			if err := fs.filer.CreateEntry(ctx, newFileEntry(dir+"/0001_3.part", 9), nil, false, false, nil, false, 255); err != nil {
				t.Fatal(err)
			}
		}
		r, err = fs.ObjectTransaction(ctx, second)
		if err != nil {
			t.Fatal(err)
		}
		if r.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED || store.entries[versions+"/v_2"] != nil {
			t.Errorf("partial=%v: stale completion accepted: %v", partial, r)
		}
		var queued []string
		fs.filer.FileIdDeletionQueue.Consume(func(ids []string) { queued = append(queued, ids...) })
		if partial && len(queued) != 0 || !partial && (len(queued) != 1 || queued[0] != "3,02637037d6") {
			t.Errorf("partial=%v: queued %v", partial, queued)
		}
		if partial {
			// Rolling back the failed version reopens the upload for a fresh commit.
			delete(store.entries, versions+"/v_1")
			r, err = fs.ObjectTransaction(ctx, second)
			if err != nil || r.Error != "" || store.entries[versions+"/v_2"] == nil {
				t.Fatalf("retry after rollback: %v %v", r, err)
			}
			var afterRollback []string
			fs.filer.FileIdDeletionQueue.Consume(func(ids []string) { afterRollback = append(afterRollback, ids...) })
			if len(afterRollback) != 1 || afterRollback[0] != "3,01637037d6" {
				t.Errorf("after rollback queued %v, want [3,01637037d6]", afterRollback)
			}
		}
	}

	t.Run("null_slot_partial_commit_and_guarded_recovery", func(t *testing.T) {
		fs, store := newTxnTestServer(t, map[string]*filer.Entry{bucket: newDirectoryEntry(bucket, 1), uploads: newDirectoryEntry(uploads, 2), dir: newDirectoryEntry(dir, 3)})
		store.entries[dir].Extended = map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte("obj")}
		mkCommit := func(i int) *filer_pb.ObjectTransactionRequest {
			name := fmt.Sprintf("0001_%d.part", i)
			e := newFileEntry(dir+"/"+name, uint64(i+4))
			e.Chunks = []*filer_pb.FileChunk{{FileId: fmt.Sprintf("3,%02d637037d6", i), Size: 11}}
			store.entries[string(e.FullPath)] = e
			return &filer_pb.ObjectTransactionRequest{LockKey: obj, Mutations: []*filer_pb.ObjectMutation{{
				Type: filer_pb.ObjectMutation_PUT, Directory: bucket, Entry: &filer_pb.Entry{Name: "obj", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 11}, Chunks: e.Chunks, Extended: map[string][]byte{s3_constants.SeaweedFSUploadId: []byte("u1")}}, ConditionKey: dir, Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_EXISTS}}}},
				{Type: filer_pb.ObjectMutation_DELETE, Directory: uploads, Name: "u1", IsRecursive: true, MultipartParts: []string{name}},
			}}
		}
		first, second := mkCommit(1), mkCommit(2)
		store.listErr = fmt.Errorf("list failed")
		ctx := context.Background()
		if r, err := fs.ObjectTransaction(ctx, first); err != nil || r.Error == "" || store.entries[obj] == nil {
			t.Fatalf("partial commit = %v, %v", r, err)
		}
		store.listErr = nil
		if r, err := fs.ObjectTransaction(ctx, second); err != nil || r.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
			t.Fatalf("competing commit over pending null slot = %v, %v; want PRECONDITION_FAILED", r, err)
		}
		for _, name := range []string{"prior_version", "delete_marker", "new_manifest"} {
			t.Run(name, func(t *testing.T) {
				prior := "7c2d"
				if name == "delete_marker" {
					prior = "null"
				}
				fs, store := newTxnTestServer(t, map[string]*filer.Entry{bucket: newDirectoryEntry(bucket, 1), uploads: newDirectoryEntry(uploads, 2), dir: newDirectoryEntry(dir, 3), versions: newDirectoryEntry(versions, 4)})
				store.entries[dir].Extended = map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte("obj")}
				store.entries[versions].Extended = map[string][]byte{s3_constants.ExtLatestVersionIdKey: []byte(prior), s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + prior)}
				version := newFileEntry(versions+"/v_"+prior, 5)
				version.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte(prior)}
				if prior == "null" {
					version.Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
				}
				store.entries[string(version.FullPath)] = version
				req := proto.Clone(first).(*filer_pb.ObjectTransactionRequest)
				req.Mutations[0].Entry.Extended[s3_constants.ExtVersionIdKey] = []byte("null")
				part := newFileEntry(dir+"/0001_1.part", 6)
				part.Chunks = req.Mutations[0].Entry.Chunks
				store.entries[string(part.FullPath)] = part
				if name == "new_manifest" {
					// A retried completion can fold the same part into a fresh manifest.
					var volume *reuseManifestVolume
					fs, volume = newReuseManifestServer(t, store)
					manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: part.Chunks})
					if err != nil {
						t.Fatal(err)
					}
					for _, id := range []string{"1,01637037d6", "1,02637037d6"} {
						volume.blobs[filer.ChunkIdentity(id)] = manifest
					}
					req.Mutations[0].Entry.Chunks = []*filer_pb.FileChunk{{FileId: "1,01637037d6", Size: 11, IsChunkManifest: true}}
				}
				store.listErr = fmt.Errorf("list failed")
				if r, err := fs.ObjectTransaction(ctx, req); err != nil || r.Error == "" || r.GetFailedMutation() != 1 || store.entries[obj] == nil {
					t.Fatalf("partial suspended commit = %v, %v", r, err)
				}
				store.listErr = nil
				competing := proto.Clone(second).(*filer_pb.ObjectTransactionRequest)
				competing.Mutations[0].Entry.Extended[s3_constants.ExtVersionIdKey] = []byte("null")
				if r, err := fs.ObjectTransaction(ctx, competing); err != nil || r.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
					t.Fatalf("competing suspended replay = %v, %v", r, err)
				}
				// A retry with matching PUT chunks but mismatched MultipartParts must be refused.
				late := newFileEntry(dir+"/0001_2.part", 7)
				late.Chunks = []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 11}}
				store.entries[string(late.FullPath)] = late
				mismatchedParts := proto.Clone(req).(*filer_pb.ObjectTransactionRequest)
				mismatchedParts.Mutations[1].MultipartParts = []string{"0001_2.part"}
				if r, err := fs.ObjectTransaction(ctx, mismatchedParts); err != nil || r.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
					t.Fatalf("mismatched MultipartParts suspended replay = %v, %v", r, err)
				}
				if name == "new_manifest" {
					req.Mutations[0].Entry.Chunks = []*filer_pb.FileChunk{{FileId: "1,02637037d6", Size: 11, IsChunkManifest: true}}
				}
				if r, err := fs.ObjectTransaction(ctx, req); err != nil || r.Error != "" || store.entries[dir] != nil || !chunkFidsEqual(store.entries[obj], filer_pb.FileIdsString(req.Mutations[0].Entry.Chunks)) {
					t.Fatalf("suspended replay = %v, %v", r, err)
				}
				var queued []string
				fs.filer.FileIdDeletionQueue.Consume(func(ids []string) { queued = append(queued, ids...) })
				slices.Sort(queued)
				wantQueued := []string{"3,02637037d6"}
				if name == "new_manifest" {
					wantQueued = []string{"1,01637037d6", "3,02637037d6"}
				}
				if !slices.Equal(queued, wantQueued) {
					t.Errorf("suspended replay queued %v, want %v", queued, wantQueued)
				}
			})
		}
		// Guarded recovery refuses when the expected chunks do not match.
		badRecovery := &filer_pb.ObjectTransactionRequest{LockKey: obj, Mutations: []*filer_pb.ObjectMutation{{
			Type: filer_pb.ObjectMutation_DELETE, Directory: uploads, Name: "u1", IsRecursive: true, MultipartParts: []string{"0001_2.part"},
			ConditionKey: obj, Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
				{Kind: filer_pb.WriteCondition_IF_EXISTS},
				{Kind: filer_pb.WriteCondition_IF_CHUNKS_EQUAL, Fids: []string{"3,02637037d6"}},
			}},
		}}}
		if r, err := fs.ObjectTransaction(ctx, badRecovery); err != nil || r.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
			t.Fatalf("mismatched recovery = %v, %v; want PRECONDITION_FAILED", r, err)
		}
		// Guarded recovery with the committed chunks removes the upload and reclaims the superseded attempt.
		goodRecovery := &filer_pb.ObjectTransactionRequest{LockKey: obj, Mutations: []*filer_pb.ObjectMutation{{
			Type: filer_pb.ObjectMutation_DELETE, Directory: uploads, Name: "u1", IsRecursive: true, MultipartParts: []string{"0001_1.part"},
			ConditionKey: obj, Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
				{Kind: filer_pb.WriteCondition_IF_EXISTS},
				{Kind: filer_pb.WriteCondition_IF_CHUNKS_EQUAL, Fids: []string{"3,01637037d6"}},
			}},
		}}}
		if r, err := fs.ObjectTransaction(ctx, goodRecovery); err != nil || r.Error != "" || store.entries[dir] != nil {
			t.Fatalf("matching recovery = %v, %v", r, err)
		}
		var queued []string
		fs.filer.FileIdDeletionQueue.Consume(func(ids []string) { queued = append(queued, ids...) })
		if len(queued) != 1 || queued[0] != "3,02637037d6" {
			t.Errorf("recovery queued %v, want [3,02637037d6]", queued)
		}
	})

	t.Run("serializes_late_part_create_with_upload_removal", func(t *testing.T) {
		fs, store := newTxnTestServer(t, map[string]*filer.Entry{
			bucket:  newDirectoryEntry(bucket, 1),
			uploads: newDirectoryEntry(uploads, 2),
			dir:     newDirectoryEntry(dir, 3),
		})
		store.entries[dir].Extended = map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte("obj")}
		selected := newFileEntry(dir+"/0001_1.part", 4)
		selected.Chunks = []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 11}}
		store.entries[string(selected.FullPath)] = selected

		// Attempt to publish a late retry right between listing and DeleteFolderChildren.
		ctx := context.Background()
		lateDone := make(chan error, 1)
		lateInserted := make(chan struct{}, 1)
		store.afterOp = func(op string, p util.FullPath) {
			if op == "insert" && p == dir+"/0001_late.part" {
				select {
				case lateInserted <- struct{}{}:
				default:
				}
			}
		}
		store.afterList = func(p util.FullPath) {
			if p != dir {
				return
			}
			if lock, ok := fs.entryLockTable.TryAcquireLock("part ancestor", dir, util.SharedLock); ok {
				fs.entryLockTable.ReleaseLock(dir, lock)
				t.Error("upload directory not locked during removal")
			}
			go func() {
				resp, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
					Directory: dir,
					Entry: &filer_pb.Entry{
						Name:       "0001_late.part",
						Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 11},
						Chunks:     []*filer_pb.FileChunk{{FileId: "3,09637037d6", Size: 11}},
					},
				})
				if err == nil && resp.Error != "" {
					err = fmt.Errorf("%s", resp.Error)
				}
				lateDone <- err
			}()
			// Give the goroutine a brief moment to reach the upload lock;
			// without serialization it inserts immediately and gets erased unqueued.
			select {
			case <-lateInserted:
				t.Error("late .part CreateEntry interleaved between listing and DeleteFolderChildren")
			case <-time.After(25 * time.Millisecond):
			}
		}

		resp, err := fs.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{
			LockKey: obj,
			Mutations: []*filer_pb.ObjectMutation{
				{
					Type: filer_pb.ObjectMutation_PUT, Directory: bucket,
					Entry:        &filer_pb.Entry{Name: "obj", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 11}, Chunks: selected.Chunks, Extended: map[string][]byte{s3_constants.SeaweedFSUploadId: []byte("u1")}},
					ConditionKey: dir, Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_EXISTS}}},
				},
				{Type: filer_pb.ObjectMutation_DELETE, Directory: uploads, Name: "u1", IsRecursive: true, MultipartParts: []string{"0001_1.part"}},
			},
		})
		if err != nil || resp.Error != "" {
			t.Fatalf("ObjectTransaction: %v %v", resp, err)
		}
		if createErr := <-lateDone; createErr != nil {
			t.Fatalf("late CreateEntry: %v", createErr)
		}
		// Because CreateEntry waited until removal finished, the late part either
		// survives in a bare directory for the gateway's checkUploadStillOpen to
		// reclaim, or had its chunks queued — never silently erased unqueued.
		store.mu.Lock()
		lateEntry := store.entries[dir+"/0001_late.part"]
		bareDir := store.entries[dir]
		store.mu.Unlock()
		if lateEntry == nil {
			t.Fatal("late part was erased without queueing its chunk")
		}
		if bareDir != nil && len(bareDir.Extended[s3_constants.ExtMultipartObjectKey]) != 0 {
			t.Error("recreated directory unexpectedly still carries upload metadata")
		}
	})
}

// A delete of the latest version repoints to the next newest one. That can be the
// null version, an object at the key's own path or a delete marker that sorts last:
// it was passed over, and an older version became current.
func TestDeleteOfTheLatestVersionMindsTheNullVersion(t *testing.T) {
	at := func(sec int64) time.Time { return time.Unix(1700000000+sec, 0) }
	name := func(sec int64) string { return fmt.Sprintf("v_%016x%016x", at(sec).UnixNano(), 1) }
	stored := func(sec int64, change func(entry *filer.Entry)) *filer.Entry {
		entry := &filer.Entry{Attr: filer.Attr{Inode: 1, Mtime: at(sec), Crtime: at(sec), Mode: 0644, Mime: "text/plain"}, Extended: map[string][]byte{}}
		if change != nil {
			change(entry)
		}
		return entry
	}
	directory := func(entry *filer.Entry) { entry.Mode, entry.Mime = os.ModeDir|0755, "" }
	slashKey := func(entry *filer.Entry) { entry.Mode, entry.Mime = os.ModeDir|0755, s3_constants.FolderMimeType }
	prefixObject := func(entry *filer.Entry) {
		entry.Mode, entry.Extended[s3_constants.SeaweedFSPrefixObject] = os.ModeDir|0755, []byte("true")
	}
	versionOf := func(id string) func(entry *filer.Entry) {
		return func(entry *filer.Entry) { entry.Extended[s3_constants.ExtVersionIdKey] = []byte(id) }
	}
	both := []int64{100, 300}
	for _, tc := range []struct {
		name          string
		key           string
		versions      []int64
		object        *filer.Entry // the null version at the key's own path
		marker        int64        // or as a delete marker, of that time
		deleted, want string       // want is "null" for the object, and empty for none
	}{
		{"null version written in between", "k", both, stored(200, nil), 0, name(300), "null"},
		{"older null version", "k", both, stored(50, nil), 0, name(300), name(100)},
		{"null version of the same second", "k", both, stored(100, nil), 0, name(300), name(100)},
		{"no null version", "k", both, nil, 0, name(300), name(100)},
		{"directory of other keys", "k", both, stored(200, directory), 0, name(300), name(100)},
		{"null version on such a directory", "k", both, stored(200, prefixObject), 0, name(300), "null"},
		{"null version of the key with a slash", "k", both, stored(200, slashKey), 0, name(300), name(100)},
		{"key with a slash", "k/", both, stored(200, slashKey), 0, name(300), "null"},
		{"key with a slash next to the object", "k/", both, stored(200, prefixObject), 0, name(300), name(100)},
		{"no other version", "k", []int64{300}, stored(50, nil), 0, name(300), "null"},
		{"no other version and no null version", "k", []int64{300}, nil, 0, name(300), ""},
		{"not the latest version", "k", both, stored(200, nil), 0, name(100), name(300)},
		{"null delete marker written in between", "k", both, nil, 200, name(300), "v_null"},
		{"older null delete marker", "k", both, nil, 50, name(300), name(100)},
		{"null delete marker of the same second", "k", both, nil, 100, name(300), name(100)},
		{"null delete marker on a directory of other keys", "k", both, stored(200, directory), 200, name(300), "v_null"},
		{"no other version but a null delete marker", "k", []int64{300}, nil, 50, name(300), "v_null"},
		{"null delete marker the null version replaced", "k", []int64{300}, stored(200, nil), 200, name(300), "null"},
		{"the null delete marker itself", "k", []int64{100}, nil, 200, "v_null", name(100)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			versions, latest := "/buckets/b/"+tc.key+s3_constants.VersionsFolder, "v_null"
			entries := map[string]*filer.Entry{"/buckets/b": stored(0, directory)}
			for _, sec := range tc.versions {
				entries[versions+"/"+name(sec)] = stored(sec, versionOf(name(sec)[2:]))
				if sec > tc.marker {
					latest = name(sec)
				}
			}
			if tc.marker != 0 {
				entries[versions+"/v_null"] = stored(tc.marker, func(entry *filer.Entry) {
					versionOf("null")(entry)
					entry.Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
				})
			}
			entries[versions] = stored(0, func(entry *filer.Entry) {
				directory(entry)
				entry.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte(latest)
				entry.Extended[s3_constants.ExtLatestVersionIdKey] = []byte(latest[2:])
				entry.Extended[s3_constants.ExtLatestVersionSizeKey] = []byte("7")
			})
			if tc.object != nil {
				entries["/buckets/b/k"] = tc.object
			}
			fs, store := newTxnTestServer(t, entries)
			dir, folder := util.FullPath(versions).DirAndName()

			resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
				LockKey: "/buckets/b/" + tc.key,
				Mutations: []*filer_pb.ObjectMutation{
					{Type: filer_pb.ObjectMutation_RECOMPUTE_LATEST, Directory: dir, Name: folder, Recompute: &filer_pb.Recompute{
						ScanDir: versions, Descending: true, NameToKey: s3_constants.ExtLatestVersionFileNameKey, SizeToKey: s3_constants.ExtLatestVersionSizeKey,
						CopyExtended: map[string]string{
							s3_constants.ExtLatestVersionIdKey:          s3_constants.ExtVersionIdKey,
							s3_constants.ExtLatestVersionIsDeleteMarker: s3_constants.ExtDeleteMarkerKey,
							s3_constants.ExtNullVersionIsLatestKey:      s3_constants.ExtNullVersionIsLatestKey,
						},
						ExcludeName: tc.deleted, OnlyIfCurrentName: tc.deleted,
					}},
					{Type: filer_pb.ObjectMutation_DELETE, Directory: versions, Name: tc.deleted},
				},
			})
			if err != nil || resp.Error != "" {
				t.Fatalf("delete: %v %q", err, resp.GetError())
			}

			pointer := store.entries[versions].Extended
			id, file, size := string(pointer[s3_constants.ExtLatestVersionIdKey]), string(pointer[s3_constants.ExtLatestVersionFileNameKey]), pointer[s3_constants.ExtLatestVersionSizeKey]
			if string(pointer[s3_constants.ExtNullVersionIsLatestKey]) == "true" {
				if id != "" || file != "" || size != nil {
					t.Errorf("the null version is the latest, and so is %s in %s with %s bytes", id, file, size)
				}
				file = "null"
			} else if file != "" && file != "v_"+id {
				t.Errorf("the latest version is %s, in %s", id, file)
			}
			if file != tc.want {
				t.Errorf("latest version = %q, want %q", file, tc.want)
			}
			if deleted := string(pointer[s3_constants.ExtLatestVersionIsDeleteMarker]) == "true"; deleted != (tc.want == "v_null") {
				t.Errorf("latest version is a delete marker = %v", deleted)
			}
		})
	}
}

// The path of the versions folder is a key as well: an object stored there is not the
// parent that goes with the last version.
func TestObjectTransactionDeleteKeepsTheObjectAtTheParent(t *testing.T) {
	const parent = "/buckets/b/obj.versions"
	now := time.Unix(1700000000, 0)
	dir := os.ModeDir | 0755
	version := &filer.Entry{Attr: filer.Attr{Inode: 10, Mtime: now, Crtime: now, Mode: 0644}}
	owner := map[string][]byte{s3_constants.ExtAmzOwnerKey: []byte("alice")}
	cases := []struct {
		name        string
		parent      *filer.Entry
		withVersion bool
		kept        bool
	}{
		{"file", &filer.Entry{Attr: filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: 0644}, Extended: owner}, false, true},
		{"marker", &filer.Entry{Attr: filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: dir, Mime: s3_constants.FolderMimeType}, Extended: owner}, false, true},
		{"marker that held a version", &filer.Entry{Attr: filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: dir, Mime: s3_constants.FolderMimeType}, Extended: owner}, true, true},
		{"typed folder that held a version", &filer.Entry{Attr: filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: dir, Mime: s3_constants.FolderMimeType}}, true, false},
		{"typed folder without one", &filer.Entry{Attr: filer.Attr{Inode: 2, Mtime: now, Crtime: now, Mode: dir, Mime: s3_constants.FolderMimeType}}, false, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			entries := map[string]*filer.Entry{parent: c.parent}
			if c.withVersion {
				entries[parent+"/v_a"] = version
			}
			fs, store := newTxnTestServer(t, entries)
			resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
				LockKey:   "/buckets/b/obj",
				Mutations: []*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_DELETE, Directory: parent, Name: "v_a", IsDeleteData: true, RemoveEmptyParent: true}},
			})
			if err != nil || resp.Error != "" {
				t.Fatalf("txn failed: err=%v resp=%q", err, resp.Error)
			}
			if _, ok := store.entries[parent+"/v_a"]; ok {
				t.Error("the version should be deleted")
			}
			if _, ok := store.entries[parent]; ok != c.kept {
				t.Errorf("entry at the parent's path kept = %v, want %v", ok, c.kept)
			}
		})
	}
}
