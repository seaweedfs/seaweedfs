package weed_server

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// RECOMPUTE_LATEST must emit a metadata notification for the pointer it writes.
// Without it the recomputed latest-version pointer lives only in the filer that
// processed the mutation, so peer filers never learn the current version and
// their ListObjects undercount versioned buckets.
func TestRecomputeLatestEmitsPointerUpdateEvent(t *testing.T) {
	store := newRenameTestStore()
	store.entries["/buckets/b/obj.versions"] = newDirectoryEntry("/buckets/b/obj.versions", 10)
	version := newFileEntry("/buckets/b/obj.versions/v_123", 11)
	version.Extended = map[string][]byte{"vid": []byte("123")}
	store.entries["/buckets/b/obj.versions/v_123"] = version

	queue := &captureQueue{}
	swapNotificationQueue(t, queue)

	server := &FilerServer{filer: newRenameTestFiler(t, store)}
	m := &filer_pb.ObjectMutation{
		Type:      filer_pb.ObjectMutation_RECOMPUTE_LATEST,
		Directory: "/buckets/b",
		Name:      "obj.versions",
		Recompute: &filer_pb.Recompute{
			ScanDir:      "/buckets/b/obj.versions",
			Descending:   true,
			NameToKey:    "latest-file",
			CopyExtended: map[string]string{"latest-vid": "vid"},
		},
	}
	if _, err := server.applyObjectMutation(context.Background(), m, false, nil); err != nil {
		t.Fatalf("applyObjectMutation: %v", err)
	}

	// Pointer is persisted locally.
	ptr, err := store.FindEntry(context.Background(), "/buckets/b/obj.versions")
	if err != nil {
		t.Fatalf("find pointer: %v", err)
	}
	if got := string(ptr.Extended["latest-vid"]); got != "123" {
		t.Fatalf("pointer latest-vid = %q, want 123", got)
	}

	// ...and it is announced so peers replicate it.
	events := queue.snapshot()
	if len(events) != 1 {
		t.Fatalf("event count = %d, want 1", len(events))
	}
	e := events[0]
	if e.notification.NewEntry == nil || e.notification.NewEntry.Name != "obj.versions" {
		t.Fatalf("event new entry = %+v, want obj.versions", e.notification.NewEntry)
	}
	if got := string(e.notification.NewEntry.Extended["latest-vid"]); got != "123" {
		t.Fatalf("event latest-vid = %q, want 123", got)
	}
	if e.notification.OldEntry != nil && len(e.notification.OldEntry.Extended["latest-vid"]) != 0 {
		t.Fatalf("event old entry already had pointer: %+v", e.notification.OldEntry)
	}
}

// The name of the prior latest version is that of a child of the scanned folder.
func TestRecomputeLatestDemotesOnlyChildren(t *testing.T) {
	const dir, other = "/buckets/b/obj.versions", "/buckets/b/other.versions/v_1"
	const key = s3_constants.ExtLatestVersionFileNameKey
	store := newRenameTestStore()
	store.entries[dir] = newDirectoryEntry(dir, 10)
	store.entries[dir].Extended = map[string][]byte{key: []byte("../other.versions/v_1")}
	const newest = "v_19000000000000000000000000000001"
	store.entries[dir+"/"+newest] = newFileEntry(dir+"/"+newest, 11)
	store.entries[other] = newFileEntry(other, 12)
	swapNotificationQueue(t, &captureQueue{})
	server := &FilerServer{filer: newRenameTestFiler(t, store)}

	_, _, err := server.latestVersionedConditionEntry(t.Context(), dir)
	if !errors.Is(err, errNoLatestVersionPointer) {
		t.Errorf("latestVersionedConditionEntry: %v, want no pointer", err)
	}
	if _, err := server.applyObjectMutation(t.Context(), &filer_pb.ObjectMutation{
		Type:      filer_pb.ObjectMutation_RECOMPUTE_LATEST,
		Directory: "/buckets/b",
		Name:      "obj.versions",
		Recompute: &filer_pb.Recompute{ScanDir: dir, NameToKey: key, DemoteKey: "noncurrent-since", DemoteValue: []byte("999")},
	}, false, nil); err != nil {
		t.Fatal(err)
	}
	if got := string(findTestEntry(t, store, dir).Extended[key]); got != newest {
		t.Errorf("pointer = %q, want %q", got, newest)
	}
	if got := findTestEntry(t, store, other).Extended["noncurrent-since"]; got != nil {
		t.Errorf("%s was stamped %q", other, got)
	}
}

// A previous PUT that left v_null current may already have introduced a
// raw timestamp alongside inverted IDs. Neither lexical extreme is newest.
func TestRecomputeLatestAfterNullMarker(t *testing.T) {
	t.Run("older gateway", func(t *testing.T) { checkResumedVersion(t, true, "") })
	t.Run("legacy write", func(t *testing.T) { checkResumedVersion(t, true, "v_null") })
	t.Run("inverted write with legacy prefix", func(t *testing.T) { checkResumedVersion(t, false, "") })
}

func checkResumedVersion(t *testing.T, descending bool, exclude string) {
	t.Helper()
	const dir = "/buckets/b/obj.versions"
	const newest = "v_19000000000000000000000000000001"
	const older = "v_68000000000000000000000000000002"
	const key = s3_constants.ExtLatestVersionFileNameKey
	store := newRenameTestStore()
	pointer := newDirectoryEntry(dir, 10)
	pointer.Extended = map[string][]byte{key: []byte("v_null")}
	store.entries[dir] = pointer
	for i, name := range []string{"v_null", older, newest, "v_17000000000000000000000000000003"} {
		store.entries[dir+"/"+name] = newFileEntry(dir+"/"+name, uint64(i+11))
	}
	swapNotificationQueue(t, &captureQueue{})
	server := &FilerServer{filer: newRenameTestFiler(t, store)}
	m := &filer_pb.ObjectMutation{
		Type:      filer_pb.ObjectMutation_RECOMPUTE_LATEST,
		Directory: "/buckets/b",
		Name:      "obj.versions",
		Recompute: &filer_pb.Recompute{
			ScanDir: dir, Descending: descending, NameToKey: key, ExcludeName: exclude,
			DemoteKey: "noncurrent-since", DemoteValue: []byte("999"),
		},
	}
	if _, err := server.applyObjectMutation(t.Context(), m, false, nil); err != nil {
		t.Fatal(err)
	}
	if got := string(findTestEntry(t, store, dir).Extended[key]); got != newest {
		t.Fatalf("latest = %q, want %q", got, newest)
	}
	if got := string(findTestEntry(t, store, dir+"/v_null").Extended["noncurrent-since"]); got != "999" {
		t.Fatalf("null marker noncurrent-since = %q, want 999", got)
	}
}

type versionListStore struct {
	*renameTestStore
	limits []int64
}

func (s *versionListStore) ListDirectoryPrefixedEntries(ctx context.Context, dir util.FullPath, start string, inclusive bool, limit int64, prefix string, each filer.ListEachEntryFunc) (string, error) {
	s.limits = append(s.limits, limit)
	return s.renameTestStore.ListDirectoryPrefixedEntries(ctx, dir, start, inclusive, limit, prefix, each)
}

func TestRecomputeLatestInvertedAfterNullMarker(t *testing.T) {
	const dir = "/buckets/b/obj.versions"
	const key = s3_constants.ExtLatestVersionFileNameKey
	const latest = "v_68000000000000000000000000000001"
	store := &versionListStore{renameTestStore: newRenameTestStore()}
	store.entries[dir] = newDirectoryEntry(dir, 10)
	for i, name := range []string{"v_null", latest, "v_69000000000000000000000000000002"} {
		store.entries[dir+"/"+name] = newFileEntry(dir+"/"+name, uint64(i+11))
	}
	swapNotificationQueue(t, &captureQueue{})
	server := &FilerServer{filer: newRenameTestFiler(t, store)}
	m := &filer_pb.ObjectMutation{
		Type: filer_pb.ObjectMutation_RECOMPUTE_LATEST, Directory: "/buckets/b", Name: "obj.versions",
		Recompute: &filer_pb.Recompute{ScanDir: dir, NameToKey: key},
	}
	for _, extraChild := range []bool{false, true} {
		store.entries[dir].Extended = map[string][]byte{key: []byte("v_null")}
		if extraChild {
			store.entries[dir+"/0"] = newDirectoryEntry(dir+"/0", 14)
		}
		if _, err := server.applyObjectMutation(t.Context(), m, false, nil); err != nil {
			t.Fatal(err)
		}
		if got := string(findTestEntry(t, store.renameTestStore, dir).Extended[key]); got != latest {
			t.Fatalf("extra child %t: latest = %q, want %q", extraChild, got, latest)
		}
		if !extraChild && (len(store.limits) != 1 || store.limits[0] != 1) {
			t.Fatalf("ordered listing limits = %v, want [1]", store.limits)
		}
	}
}

// Match the off-ring selector: numbered versions outrank a null marker,
// even one created after A. Only promote it once all numbered versions go.
func TestRecomputeLatestDeleteAcrossNullMarker(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%t", legacy), func(t *testing.T) {
			const dir = "/buckets/b/obj.versions"
			const key = s3_constants.ExtLatestVersionFileNameKey
			markerTime := time.Unix(1700000000, 500)
			version := func(delta int64) string {
				ts := markerTime.UnixNano() + delta
				if !legacy {
					ts = math.MaxInt64 - ts
				}
				return fmt.Sprintf("v_%016x%016x", ts, 0)
			}
			a, b, c := version(-100), version(100), version(200)
			store := newRenameTestStore()
			pointer := newDirectoryEntry(dir, 10)
			pointer.Extended = map[string][]byte{key: []byte(c)}
			store.entries[dir] = pointer
			for i, name := range []string{a, "v_null", b, c} {
				store.entries[dir+"/"+name] = newFileEntry(dir+"/"+name, uint64(i+11))
			}
			store.entries[dir+"/v_null"].Attr.Mtime = markerTime
			store.entries[dir+"/v_null"].Extended = map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true")}
			swapNotificationQueue(t, &captureQueue{})
			server := &FilerServer{filer: newRenameTestFiler(t, store)}
			for _, step := range []struct{ remove, want string }{{c, b}, {b, a}, {a, "v_null"}} {
				m := &filer_pb.ObjectMutation{
					Type: filer_pb.ObjectMutation_RECOMPUTE_LATEST, Directory: "/buckets/b", Name: "obj.versions",
					Recompute: &filer_pb.Recompute{
						ScanDir: dir, Descending: legacy, NameToKey: key,
						ExcludeName: step.remove, OnlyIfCurrentName: step.remove,
					},
				}
				if _, err := server.applyObjectMutation(t.Context(), m, false, nil); err != nil {
					t.Fatal(err)
				}
				if got := string(findTestEntry(t, store, dir).Extended[key]); got != step.want {
					t.Fatalf("after removing %s, latest = %q, want %q", step.remove, got, step.want)
				}
				delete(store.entries, dir+"/"+step.remove)
			}
		})
	}
}

// A pointer flip that demotes the prior latest must announce both the pointer
// update and the demote stamp, so a peer's view of both entries stays correct.
func TestRecomputeLatestDemoteEmitsEvent(t *testing.T) {
	store := newRenameTestStore()
	pointer := newDirectoryEntry("/buckets/b/obj.versions", 10)
	pointer.Extended = map[string][]byte{"latest-file": []byte("v_100"), "latest-vid": []byte("100")}
	store.entries["/buckets/b/obj.versions"] = pointer

	prior := newFileEntry("/buckets/b/obj.versions/v_100", 11)
	prior.Extended = map[string][]byte{"vid": []byte("100")}
	store.entries["/buckets/b/obj.versions/v_100"] = prior

	latest := newFileEntry("/buckets/b/obj.versions/v_200", 12)
	latest.Extended = map[string][]byte{"vid": []byte("200")}
	store.entries["/buckets/b/obj.versions/v_200"] = latest

	queue := &captureQueue{}
	swapNotificationQueue(t, queue)

	server := &FilerServer{filer: newRenameTestFiler(t, store)}
	m := &filer_pb.ObjectMutation{
		Type:      filer_pb.ObjectMutation_RECOMPUTE_LATEST,
		Directory: "/buckets/b",
		Name:      "obj.versions",
		Recompute: &filer_pb.Recompute{
			ScanDir:      "/buckets/b/obj.versions",
			Descending:   true,
			NameToKey:    "latest-file",
			CopyExtended: map[string]string{"latest-vid": "vid"},
			DemoteKey:    "noncurrent-since",
			DemoteValue:  []byte("999"),
		},
	}
	if _, err := server.applyObjectMutation(context.Background(), m, false, nil); err != nil {
		t.Fatalf("applyObjectMutation: %v", err)
	}

	gotPtr, err := store.FindEntry(context.Background(), "/buckets/b/obj.versions")
	if err != nil {
		t.Fatalf("find pointer: %v", err)
	}
	if got := string(gotPtr.Extended["latest-file"]); got != "v_200" {
		t.Fatalf("pointer latest-file = %q, want v_200", got)
	}
	gotPrior, err := store.FindEntry(context.Background(), "/buckets/b/obj.versions/v_100")
	if err != nil {
		t.Fatalf("find prior: %v", err)
	}
	if got := string(gotPrior.Extended["noncurrent-since"]); got != "999" {
		t.Fatalf("prior noncurrent-since = %q, want 999", got)
	}

	var sawPointer, sawDemote bool
	for _, e := range queue.snapshot() {
		if e.notification.NewEntry == nil {
			continue
		}
		switch e.notification.NewEntry.Name {
		case "obj.versions":
			if string(e.notification.NewEntry.Extended["latest-file"]) == "v_200" {
				sawPointer = true
			}
		case "v_100":
			if string(e.notification.NewEntry.Extended["noncurrent-since"]) == "999" {
				sawDemote = true
			}
		}
	}
	if !sawPointer {
		t.Fatalf("missing pointer-flip event: %+v", queue.snapshot())
	}
	if !sawDemote {
		t.Fatalf("missing demote event: %+v", queue.snapshot())
	}
}

// OnlyIfCurrentName scopes a recompute to the case where the pointer still
// names a given child — a version delete repoints only while the pointer names
// the deleted version, so a noncurrent delete cannot resurrect an older
// version over a cleared or moved pointer.
func TestRecomputeLatestOnlyIfCurrentName(t *testing.T) {
	newMutation := func() *filer_pb.ObjectMutation {
		return &filer_pb.ObjectMutation{
			Type:      filer_pb.ObjectMutation_RECOMPUTE_LATEST,
			Directory: "/buckets/b",
			Name:      "obj.versions",
			Recompute: &filer_pb.Recompute{
				ScanDir:           "/buckets/b/obj.versions",
				Descending:        true,
				NameToKey:         "latest-file",
				CopyExtended:      map[string]string{"latest-vid": "vid"},
				ExcludeName:       "v_200",
				OnlyIfCurrentName: "v_200",
			},
		}
	}
	newStore := func(latestFile string) *renameTestStore {
		store := newRenameTestStore()
		pointer := newDirectoryEntry("/buckets/b/obj.versions", 10)
		pointer.Extended = map[string][]byte{"latest-file": []byte(latestFile)}
		store.entries["/buckets/b/obj.versions"] = pointer
		v100 := newFileEntry("/buckets/b/obj.versions/v_100", 11)
		v100.Extended = map[string][]byte{"vid": []byte("100")}
		store.entries["/buckets/b/obj.versions/v_100"] = v100
		return store
	}

	t.Run("pointer names the deleted version", func(t *testing.T) {
		store := newStore("v_200")
		server := &FilerServer{filer: newRenameTestFiler(t, store)}
		if _, err := server.applyObjectMutation(context.Background(), newMutation(), false, nil); err != nil {
			t.Fatalf("applyObjectMutation: %v", err)
		}
		ptr, err := store.FindEntry(context.Background(), "/buckets/b/obj.versions")
		if err != nil {
			t.Fatalf("find pointer: %v", err)
		}
		if got := string(ptr.Extended["latest-file"]); got != "v_100" {
			t.Fatalf("pointer latest-file = %q, want repointed to v_100", got)
		}
	})

	t.Run("pointer names another version", func(t *testing.T) {
		store := newStore("v_other")
		server := &FilerServer{filer: newRenameTestFiler(t, store)}
		if _, err := server.applyObjectMutation(context.Background(), newMutation(), false, nil); err != nil {
			t.Fatalf("applyObjectMutation: %v", err)
		}
		ptr, err := store.FindEntry(context.Background(), "/buckets/b/obj.versions")
		if err != nil {
			t.Fatalf("find pointer: %v", err)
		}
		if got := string(ptr.Extended["latest-file"]); got != "v_other" {
			t.Fatalf("pointer latest-file = %q, want untouched v_other", got)
		}
		if _, copied := ptr.Extended["latest-vid"]; copied {
			t.Fatalf("pointer latest-vid copied on a skipped recompute: %+v", ptr.Extended)
		}
	})
}

// Deleting the latest version promotes an older one, which must not keep the
// demote stamp from its earlier noncurrent period.
func TestRecomputeLatestClearsChosenDemoteStamp(t *testing.T) {
	store := newRenameTestStore()
	pointer := newDirectoryEntry("/buckets/b/obj.versions", 10)
	pointer.Extended = map[string][]byte{"latest-file": []byte("v_200"), "latest-vid": []byte("200")}
	store.entries["/buckets/b/obj.versions"] = pointer

	older := newFileEntry("/buckets/b/obj.versions/v_100", 11)
	older.Extended = map[string][]byte{"vid": []byte("100"), "noncurrent-since": []byte("5")}
	store.entries["/buckets/b/obj.versions/v_100"] = older

	deleted := newFileEntry("/buckets/b/obj.versions/v_200", 12)
	deleted.Extended = map[string][]byte{"vid": []byte("200")}
	store.entries["/buckets/b/obj.versions/v_200"] = deleted

	swapNotificationQueue(t, &captureQueue{})
	server := &FilerServer{filer: newRenameTestFiler(t, store)}
	m := &filer_pb.ObjectMutation{
		Type:      filer_pb.ObjectMutation_RECOMPUTE_LATEST,
		Directory: "/buckets/b",
		Name:      "obj.versions",
		Recompute: &filer_pb.Recompute{
			ScanDir:           "/buckets/b/obj.versions",
			Descending:        true,
			NameToKey:         "latest-file",
			CopyExtended:      map[string]string{"latest-vid": "vid"},
			DemoteKey:         "noncurrent-since",
			DemoteValue:       []byte("999"),
			ExcludeName:       "v_200",
			OnlyIfCurrentName: "v_200",
		},
	}
	if _, err := server.applyObjectMutation(context.Background(), m, false, nil); err != nil {
		t.Fatalf("applyObjectMutation: %v", err)
	}

	gotPtr, err := store.FindEntry(context.Background(), "/buckets/b/obj.versions")
	if err != nil {
		t.Fatalf("find pointer: %v", err)
	}
	if got := string(gotPtr.Extended["latest-file"]); got != "v_100" {
		t.Fatalf("pointer latest-file = %q, want v_100", got)
	}
	gotOlder, err := store.FindEntry(context.Background(), "/buckets/b/obj.versions/v_100")
	if err != nil {
		t.Fatalf("find promoted: %v", err)
	}
	if v, ok := gotOlder.Extended["noncurrent-since"]; ok {
		t.Fatalf("promoted version kept noncurrent-since %q", v)
	}
	gotDeleted, err := store.FindEntry(context.Background(), "/buckets/b/obj.versions/v_200")
	if err != nil {
		t.Fatalf("find excluded: %v", err)
	}
	if v, ok := gotDeleted.Extended["noncurrent-since"]; ok {
		t.Fatalf("excluded version about to be deleted was stamped %q", v)
	}
}

// A version another writer holds is not rewritten inside the transaction with
// the entry read there. The returned retry waits for that writer, then clears
// the promoted version's stamp, keeping the writer's update. Once the version is
// replaced meanwhile, only a stamp from before the promotion is cleared.
func TestRecomputeLatestClearsLockedChosenVersionAfterUnlock(t *testing.T) {
	for _, tc := range []struct {
		name        string
		movePointer bool
		laterStamp  string
		wantStamp   string
	}{
		{name: "still current", wantStamp: ""},
		{name: "replaced meanwhile", movePointer: true, wantStamp: ""},
		{name: "replaced and stamped", movePointer: true, laterStamp: "1500", wantStamp: "1500"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newRenameTestStore()
			pointer := newDirectoryEntry("/buckets/b/obj.versions", 10)
			pointer.Extended = map[string][]byte{"latest-file": []byte("v_200")}
			store.entries["/buckets/b/obj.versions"] = pointer

			older := newFileEntry("/buckets/b/obj.versions/v_100", 11)
			older.Extended = map[string][]byte{"noncurrent-since": []byte("5")}
			store.entries["/buckets/b/obj.versions/v_100"] = older
			store.entries["/buckets/b/obj.versions/v_200"] = newFileEntry("/buckets/b/obj.versions/v_200", 12)

			swapNotificationQueue(t, &captureQueue{})
			server, release := serverWithHeldVersion(t, store, "/buckets/b/obj.versions/v_100")

			retry, err := server.applyObjectMutation(context.Background(), &filer_pb.ObjectMutation{
				Type:      filer_pb.ObjectMutation_RECOMPUTE_LATEST,
				Directory: "/buckets/b",
				Name:      "obj.versions",
				Recompute: &filer_pb.Recompute{
					ScanDir:     "/buckets/b/obj.versions",
					Descending:  true,
					NameToKey:   "latest-file",
					DemoteKey:   "noncurrent-since",
					DemoteValue: []byte("999"),
					ExcludeName: "v_200",
				},
			}, false, nil)
			if err != nil {
				t.Fatalf("applyObjectMutation: %v", err)
			}
			if got := string(findTestEntry(t, store, "/buckets/b/obj.versions").Extended["latest-file"]); got != "v_100" {
				t.Fatalf("pointer latest-file = %q, want v_100", got)
			}
			if got := string(findTestEntry(t, store, "/buckets/b/obj.versions/v_100").Extended["noncurrent-since"]); got != "5" {
				t.Fatalf("locked promoted version was rewritten: noncurrent-since = %q, want 5", got)
			}

			holderWritesTag(t, store, "/buckets/b/obj.versions/v_100")
			if tc.movePointer {
				movePointer(t, store, "v_300")
			}
			if tc.laterStamp != "" {
				stampTestVersion(t, store, "/buckets/b/obj.versions/v_100", tc.laterStamp)
			}
			runRetryAfterRelease(t, retry, release)

			got := findTestEntry(t, store, "/buckets/b/obj.versions/v_100")
			if stamp := string(got.Extended["noncurrent-since"]); stamp != tc.wantStamp {
				t.Fatalf("noncurrent-since = %q, want %q", stamp, tc.wantStamp)
			}
			if string(got.Extended["tag"]) != "held" {
				t.Fatalf("the holder's update was lost: %+v", got.Extended)
			}
		})
	}
}

// The displaced version is likewise stamped after the holder releases it, so a
// stale stamp it carries cannot stand for the new noncurrent period. Once the
// pointer has moved on, a stamp from before this move is dropped. A newer stamp
// from a later demotion stays either way.
func TestRecomputeLatestStampsLockedPriorVersionAfterUnlock(t *testing.T) {
	for _, tc := range []struct {
		name       string
		pointerTo  string
		laterStamp string
		wantStamp  string
	}{
		{name: "still noncurrent", wantStamp: "999"},
		{name: "current again", pointerTo: "v_100", wantStamp: ""},
		{name: "pointer moved on", pointerTo: "v_300", wantStamp: ""},
		{name: "demoted again", pointerTo: "v_300", laterStamp: "1500", wantStamp: "1500"},
		{name: "demoted again to the same winner", laterStamp: "1500", wantStamp: "1500"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newRenameTestStore()
			pointer := newDirectoryEntry("/buckets/b/obj.versions", 10)
			pointer.Extended = map[string][]byte{"latest-file": []byte("v_100")}
			store.entries["/buckets/b/obj.versions"] = pointer
			prior := newFileEntry("/buckets/b/obj.versions/v_100", 11)
			prior.Extended = map[string][]byte{"noncurrent-since": []byte("5")}
			store.entries["/buckets/b/obj.versions/v_100"] = prior
			store.entries["/buckets/b/obj.versions/v_200"] = newFileEntry("/buckets/b/obj.versions/v_200", 12)

			swapNotificationQueue(t, &captureQueue{})
			server, release := serverWithHeldVersion(t, store, "/buckets/b/obj.versions/v_100")

			retry, err := server.applyObjectMutation(context.Background(), &filer_pb.ObjectMutation{
				Type:      filer_pb.ObjectMutation_RECOMPUTE_LATEST,
				Directory: "/buckets/b",
				Name:      "obj.versions",
				Recompute: &filer_pb.Recompute{
					ScanDir:     "/buckets/b/obj.versions",
					Descending:  true,
					NameToKey:   "latest-file",
					DemoteKey:   "noncurrent-since",
					DemoteValue: []byte("999"),
				},
			}, false, nil)
			if err != nil {
				t.Fatalf("applyObjectMutation: %v", err)
			}
			if got := string(findTestEntry(t, store, "/buckets/b/obj.versions").Extended["latest-file"]); got != "v_200" {
				t.Fatalf("pointer latest-file = %q, want v_200", got)
			}
			if got := string(findTestEntry(t, store, "/buckets/b/obj.versions/v_100").Extended["noncurrent-since"]); got != "5" {
				t.Fatalf("locked prior version was rewritten: noncurrent-since = %q, want 5", got)
			}

			holderWritesTag(t, store, "/buckets/b/obj.versions/v_100")
			if tc.pointerTo != "" {
				movePointer(t, store, tc.pointerTo)
			}
			if tc.laterStamp != "" {
				stampTestVersion(t, store, "/buckets/b/obj.versions/v_100", tc.laterStamp)
			}
			runRetryAfterRelease(t, retry, release)

			got := findTestEntry(t, store, "/buckets/b/obj.versions/v_100")
			if stamp := string(got.Extended["noncurrent-since"]); stamp != tc.wantStamp {
				t.Fatalf("noncurrent-since = %q, want %q", stamp, tc.wantStamp)
			}
			if string(got.Extended["tag"]) != "held" {
				t.Fatalf("the holder's update was lost: %+v", got.Extended)
			}
		})
	}
}

func serverWithHeldVersion(t *testing.T, store *renameTestStore, path util.FullPath) (*FilerServer, func()) {
	t.Helper()
	lockTable := util.NewLockTable[util.FullPath]()
	held := lockTable.AcquireLock("UpdateEntry", path, util.ExclusiveLock)
	var once sync.Once
	release := func() { once.Do(func() { lockTable.ReleaseLock(path, held) }) }
	t.Cleanup(release)
	return &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: lockTable}, release
}

func findTestEntry(t *testing.T, store *renameTestStore, path util.FullPath) *filer.Entry {
	t.Helper()
	entry, err := store.FindEntry(context.Background(), path)
	if err != nil {
		t.Fatalf("find %s: %v", path, err)
	}
	return entry
}

func holderWritesTag(t *testing.T, store *renameTestStore, path util.FullPath) {
	t.Helper()
	setTestExtended(t, store, path, "tag", "held")
}

// stampTestVersion stands for a later demotion stamping the version.
func stampTestVersion(t *testing.T, store *renameTestStore, path util.FullPath, stamp string) {
	t.Helper()
	setTestExtended(t, store, path, "noncurrent-since", stamp)
}

func setTestExtended(t *testing.T, store *renameTestStore, path util.FullPath, key, value string) {
	t.Helper()
	entry := findTestEntry(t, store, path).ShallowClone()
	entry.Extended = maps.Clone(entry.Extended)
	entry.Extended[key] = []byte(value)
	if err := store.UpdateEntry(context.Background(), entry); err != nil {
		t.Fatalf("update %s %s: %v", path, key, err)
	}
}

func movePointer(t *testing.T, store *renameTestStore, latest string) {
	t.Helper()
	pointer := findTestEntry(t, store, "/buckets/b/obj.versions").ShallowClone()
	pointer.Extended = maps.Clone(pointer.Extended)
	pointer.Extended["latest-file"] = []byte(latest)
	if err := store.UpdateEntry(context.Background(), pointer); err != nil {
		t.Fatalf("move pointer: %v", err)
	}
}

// runRetryAfterRelease checks that retry waits for the held version lock and
// completes once it is released.
func runRetryAfterRelease(t *testing.T, retry func(), release func()) {
	t.Helper()
	if retry == nil {
		t.Fatal("no retry returned for a version another writer holds")
	}
	done := make(chan struct{})
	go func() {
		retry()
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("retry ran while the version lock was held")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("retry did not finish after the version lock was released")
	}
}

// Like Elasticsearch, this store returns children in an order unrelated to
// their names. Neither end of the listing is a name extremum.
type unorderedVersionStore struct{ *renameTestStore }

func (*unorderedVersionStore) ListsUnordered() bool { return true }

func (*unorderedVersionStore) ListDirectoryPrefixedEntries(_ context.Context, dir util.FullPath, _ string, _ bool, limit int64, _ string, each filer.ListEachEntryFunc) (string, error) {
	var last string
	for i, name := range []string{"v_c", "v_a", "v_d", "v_b"} {
		if int64(i) >= limit {
			break
		}
		entry := newFileEntry(string(dir.Child(name)), uint64(i+1))
		entry.Extended = map[string][]byte{"vid": []byte(name[2:])}
		more, err := each(entry)
		if err != nil || !more {
			return name, err
		}
		last = name
	}
	return last, nil
}

func TestRecomputeLatestOnUnorderedStore(t *testing.T) {
	const dir = "/buckets/b/obj.versions"
	store := newRenameTestStore()
	store.entries[dir] = newDirectoryEntry(dir, 10)
	fs := &FilerServer{filer: newRenameTestFiler(t, store)}
	// Only the children are on the unordered store. The pointer itself is on
	// the ordered default store.
	fs.filer.Store.AddPathSpecificStore(dir+"/", "versions", &unorderedVersionStore{newRenameTestStore()})

	for _, tc := range []struct {
		descending bool
		exclude    string
		want       string
	}{
		{false, "", "a"},
		{true, "", "d"},
		{false, "v_a", "b"},
		{true, "v_d", "c"},
	} {
		m := &filer_pb.ObjectMutation{
			Type: filer_pb.ObjectMutation_RECOMPUTE_LATEST, Directory: "/buckets/b", Name: "obj.versions",
			Recompute: &filer_pb.Recompute{
				ScanDir: dir, Descending: tc.descending, ExcludeName: tc.exclude,
				NameToKey: "file", CopyExtended: map[string]string{"latest": "vid"},
			},
		}
		if _, err := fs.applyObjectMutation(t.Context(), m, false, nil); err != nil {
			t.Fatal(err)
		}
		got := findTestEntry(t, store, dir).Extended
		if string(got["file"]) != "v_"+tc.want || string(got["latest"]) != tc.want {
			t.Errorf("descending=%t exclude=%q: got file %q, id %q, want v_%s and %s", tc.descending, tc.exclude, got["file"], got["latest"], tc.want, tc.want)
		}
	}
}

// writeWhileListingStore writes the pointer while the recompute reads the
// versions, and gives the write a moment to get through.
type writeWhileListingStore struct {
	*renameTestStore
	write func()
	done  chan struct{}
}

func (s *writeWhileListingStore) ListDirectoryPrefixedEntries(ctx context.Context, dir util.FullPath, start string, inclusive bool, limit int64, prefix string, each filer.ListEachEntryFunc) (string, error) {
	last, err := s.renameTestStore.ListDirectoryPrefixedEntries(ctx, dir, start, inclusive, limit, prefix, each)
	if write := s.write; write != nil {
		s.write = nil
		go func() { defer close(s.done); write() }()
		select {
		case <-s.done:
		case <-time.After(200 * time.Millisecond):
		}
	}
	return last, err
}

// A recompute under a condition does not write over a pointer that is written
// while it reads the versions: that write waits and comes after.
func TestGuardedRecomputeLatestHoldsThePointer(t *testing.T) {
	const dir = "/buckets/b/obj.versions"
	store := &writeWhileListingStore{renameTestStore: newRenameTestStore(), done: make(chan struct{})}
	pointer := newDirectoryEntry(dir, 10)
	store.entries[dir] = pointer
	store.entries[dir+"/v_100"] = newFileEntry(dir+"/v_100", 11)
	swapNotificationQueue(t, &captureQueue{})
	f := newRenameTestFiler(t, store)
	f.DirBucketsPath = "/buckets"
	fs := &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}

	seen := pointer.ShallowClone().ToProtoEntry()
	store.write = func() {
		marked := proto.Clone(seen).(*filer_pb.Entry)
		marked.Extended = map[string][]byte{"latest-file": []byte("v_null")}
		if _, err := fs.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: "/buckets/b", Entry: marked}); err != nil {
			t.Error(err)
		}
	}
	resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey: "/buckets/b/obj",
		Mutations: []*filer_pb.ObjectMutation{{
			Type: filer_pb.ObjectMutation_RECOMPUTE_LATEST, Directory: "/buckets/b", Name: "obj.versions",
			ConditionKey: dir,
			Condition:    &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: seen}}},
			Recompute:    &filer_pb.Recompute{ScanDir: dir, Descending: true, NameToKey: "latest-file"},
		}},
	})
	if err != nil || resp.Error != "" {
		t.Fatalf("ObjectTransaction: %v %s", err, resp.GetError())
	}
	<-store.done
	if got := string(findTestEntry(t, store.renameTestStore, dir).Extended["latest-file"]); got != "v_null" {
		t.Fatalf("latest = %q, want the v_null written meanwhile", got)
	}
}

// The keys "obj" and "obj.versions/x" share a folder: an object below the folder is
// not a version of "obj", whatever its name.
func TestRecomputeLatestPassesOverObjectsOfOtherKeys(t *testing.T) {
	const dir = "/buckets/b/obj.versions"
	const key = s3_constants.ExtLatestVersionFileNameKey
	id := func(ts int64) string { return fmt.Sprintf("%016x%016x", math.MaxInt64-ts, 0) }
	older, latest, other := id(1700000000e9), id(1700000100e9), id(1700000200e9)
	for _, tc := range []struct{ name, kept, want string }{
		{"an older version is next", "v_" + older, "v_" + older},
		{"no version is left", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newRenameTestStore()
			pointer := newDirectoryEntry(dir, 10)
			pointer.Extended = map[string][]byte{key: []byte("v_" + latest)}
			store.entries[dir] = pointer
			for i, name := range []string{"x", "v_null", "v_foo", "v_" + other} {
				entry := newFileEntry(dir+"/"+name, uint64(i+11))
				entry.Attr.Mtime = time.Unix(1700000300, 0)
				entry.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}
				store.entries[dir+"/"+name] = entry
			}
			store.entries[dir+"/v_bar"] = newFileEntry(dir+"/v_bar", 31)
			for i, version := range []string{older, latest} {
				if name := "v_" + version; version == latest || name == tc.kept {
					entry := newFileEntry(dir+"/"+name, uint64(i+21))
					entry.Attr.Mtime = time.Unix(1700000000, 0)
					entry.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte(version)}
					store.entries[dir+"/"+name] = entry
				}
			}
			swapNotificationQueue(t, &captureQueue{})
			server := &FilerServer{filer: newRenameTestFiler(t, store)}
			if _, err := server.applyObjectMutation(t.Context(), &filer_pb.ObjectMutation{
				Type: filer_pb.ObjectMutation_RECOMPUTE_LATEST, Directory: "/buckets/b", Name: "obj.versions",
				Recompute: &filer_pb.Recompute{ScanDir: dir, NameToKey: key, ExcludeName: "v_" + latest, OnlyIfCurrentName: "v_" + latest},
			}, false, nil); err != nil {
				t.Fatal(err)
			}
			if got := string(findTestEntry(t, store, dir).Extended[key]); got != tc.want {
				t.Fatalf("latest = %q, want %q", got, tc.want)
			}
		})
	}
}

// A delete of a version leaves the others alone, so it does not read them either: whether the
// folder is empty is told by one entry, and the latest version by two if the first one goes.
func TestDeleteOfAVersionDoesNotReadTheOthers(t *testing.T) {
	const dir = "/buckets/b/obj.versions"
	const key = s3_constants.ExtLatestVersionFileNameKey
	store := &versionListStore{renameTestStore: newRenameTestStore()}
	store.entries["/buckets/b"], store.entries[dir] = newDirectoryEntry("/buckets/b", 9), newDirectoryEntry(dir, 10)
	var names []string // from the newest on
	for i := range 12 {
		names = append(names, fmt.Sprintf("v_68%030x", i))
		store.entries[dir+"/"+names[i]] = newFileEntry(dir+"/"+names[i], uint64(i+11))
	}
	store.entries[dir].Extended = map[string][]byte{key: []byte(names[0])}
	swapNotificationQueue(t, &captureQueue{})
	server := &FilerServer{filer: newRenameTestFiler(t, store), option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
	listed := func(what string, want ...int64) {
		t.Helper()
		if !slices.Equal(store.limits, want) {
			t.Errorf("%s: listed up to %v entries, want %v", what, store.limits, want)
		}
		store.limits = nil
	}

	if resp, err := server.DeleteEntry(t.Context(), &filer_pb.DeleteEntryRequest{Directory: "/buckets/b", Name: "obj.versions"}); err != nil || !filer.IsNonEmptyFolderError(errors.New(resp.Error)) {
		t.Fatalf("delete of the folder: %v, %v", resp, err)
	}
	listed("delete of the folder", 2)

	remove := func(name, latest string) {
		t.Helper()
		resp, err := server.ObjectTransaction(t.Context(), &filer_pb.ObjectTransactionRequest{LockKey: "/buckets/b/obj", Mutations: []*filer_pb.ObjectMutation{
			{Type: filer_pb.ObjectMutation_RECOMPUTE_LATEST, Directory: "/buckets/b", Name: "obj.versions", Recompute: &filer_pb.Recompute{
				ScanDir: dir, NameToKey: key, ExcludeName: name, OnlyIfCurrentName: name,
			}},
			{Type: filer_pb.ObjectMutation_DELETE, Directory: dir, Name: name, IsDeleteData: true, RemoveEmptyParent: true},
		}})
		if err != nil || resp.Error != "" {
			t.Fatalf("delete %s: %v, %v", name, resp, err)
		}
		if folder := store.entries[dir]; latest == "" && folder != nil {
			t.Fatal("the empty folder stays")
		} else if latest != "" && string(folder.Extended[key]) != latest {
			t.Errorf("without %s the latest version is %s, want %s", name, folder.Extended[key], latest)
		}
	}
	remove(names[5], names[0])
	listed("delete of an older version", 2)
	remove(names[0], names[1])
	listed("delete of the latest version", 2, 2)
	store.entries[dir+"/0"] = newDirectoryEntry(dir+"/0", 40) // sorts before the versions
	remove(names[1], names[2])
	listed("delete of the latest version behind something else", 2, math.MaxInt32-1, 2)
	delete(store.entries, dir+"/0")
	for i, name := range names[6:] {
		remove(name, names[2])
		store.limits = nil
		if i == 0 && store.entries[dir+"/"+name] != nil {
			t.Errorf("%s is still there", name)
		}
	}
	remove(names[4], names[2])
	remove(names[3], names[2])
	store.limits = nil
	remove(names[2], "")
	listed("delete of the only version", 2, 2, filer.PaginationSize) // the last one is for what came into it meanwhile
}
