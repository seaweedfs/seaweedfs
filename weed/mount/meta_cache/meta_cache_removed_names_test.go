package meta_cache

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// removalTestCache returns a cache of /dir, which is not cached yet, and the
// steps the tests of removals share. What list is given as during runs once
// the listing is stored, before the build completes.
func removalTestCache(t *testing.T) (mc *MetaCache, apply func(oldName, newName string, tsNs int64, options MetadataResponseApplyOptions), list func(snapshotTsNs int64, during func(), entries ...*filer.Entry), names func() string) {
	mc, _, _, _ = newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	t.Cleanup(mc.Shutdown)
	ctx := context.Background()

	apply = func(oldName, newName string, tsNs int64, options MetadataResponseApplyOptions) {
		t.Helper()
		message := &filer_pb.EventNotification{}
		if oldName != "" {
			message.OldEntry = &filer_pb.Entry{Name: oldName}
		}
		if newName != "" {
			message.NewEntry = &filer_pb.Entry{Name: newName, CommitTsNs: tsNs, Attributes: &filer_pb.FuseAttributes{FileMode: 0100644}}
			message.NewParentPath = "/dir"
		}
		resp := &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: tsNs, EventNotification: message}
		if err := mc.ApplyMetadataResponse(ctx, resp, options); err != nil {
			t.Fatalf("apply %q -> %q at %d: %v", oldName, newName, tsNs, err)
		}
	}
	list = func(snapshotTsNs int64, during func(), entries ...*filer.Entry) {
		t.Helper()
		if err := mc.BeginDirectoryBuild(ctx, "/dir"); err != nil {
			t.Fatalf("begin build: %v", err)
		}
		if err := mc.deleteFolderChildrenForRebuild(ctx, "/dir"); err != nil {
			t.Fatalf("wipe: %v", err)
		}
		if len(entries) != 0 {
			if err := mc.doBatchInsertEntries(ctx, entries); err != nil {
				t.Fatalf("insert the listing: %v", err)
			}
		}
		if during != nil {
			during()
		}
		if err := mc.CompleteDirectoryBuild(ctx, "/dir", snapshotTsNs, nil); err != nil {
			t.Fatalf("complete build: %v", err)
		}
	}
	names = func() string {
		t.Helper()
		var found []string
		if _, err := mc.ListDirectoryEntries(ctx, "/dir", "", false, 100, func(entry *filer.Entry) (bool, error) {
			found = append(found, entry.Name())
			return true, nil
		}); err != nil {
			t.Fatalf("list: %v", err)
		}
		return strings.Join(found, " ")
	}
	return
}

// The mount applies its own delete or rename from the filer's answer, ahead of
// the subscription, and a listing's snapshot trails the listing. A peer's create
// of the file can then arrive while the directory is listed without it, or later.
func TestBuildKeepsOlderEventsOffNamesRemovedBeforeIt(t *testing.T) {
	moved := &filer.Entry{FullPath: "/dir/moved", CommitTsNs: 2000}
	for _, tc := range []struct {
		name    string
		newName string
		listed  []*filer.Entry
		evicted bool // the directory was cached when the name went, and dropped since
		during  bool // the create arrives before the build completes
	}{
		{name: "deleted"},
		{name: "renamed", newName: "moved", listed: []*filer.Entry{moved}},
		{name: "deleted, then evicted", evicted: true},
		{name: "renamed, then evicted", newName: "moved", listed: []*filer.Entry{moved}, evicted: true},
		{name: "deleted, create during the build", during: true},
		{name: "renamed, create during the build", newName: "moved", listed: []*filer.Entry{moved}, during: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mc, apply, list, names := removalTestCache(t)
			if tc.evicted {
				list(1000, nil)
			}
			apply("file", tc.newName, 2000, LocalMetadataResponseApplyOptions)
			if tc.evicted {
				if err := mc.DeleteFolderChildren(context.Background(), "/dir"); err != nil {
					t.Fatalf("evict: %v", err)
				}
			}
			create := func() { apply("", "file", 1800, SubscriberMetadataResponseApplyOptions) }
			if tc.during {
				list(1500, create, tc.listed...)
			} else {
				list(1500, nil, tc.listed...)
				create()
			}
			if got := names(); got != tc.newName {
				t.Fatalf("after the peer's create arrived: %q, want %q", got, tc.newName)
			}
			apply("file", tc.newName, 2000, SubscriberMetadataResponseApplyOptions)
			if got := names(); got != tc.newName {
				t.Fatalf("after the removal arrived again: %q, want %q", got, tc.newName)
			}
			apply("", "file", 2500, SubscriberMetadataResponseApplyOptions)
			if got, want := names(), strings.TrimSpace("file "+tc.newName); got != want {
				t.Fatalf("after a later create: %q, want %q", got, want)
			}
		})
	}
}

// A name the listing has is a later file's, and a removal the listing's
// snapshot covers says nothing about the events after it.
func TestBuildKeepsFilesCreatedAfterARemoval(t *testing.T) {
	_, apply, list, names := removalTestCache(t)
	apply("again", "", 2000, LocalMetadataResponseApplyOptions)
	apply("old", "", 1400, LocalMetadataResponseApplyOptions)
	list(1500, nil, &filer.Entry{FullPath: "/dir/again", CommitTsNs: 2200})

	apply("again", "", 2000, SubscriberMetadataResponseApplyOptions)
	apply("", "old", 1450, SubscriberMetadataResponseApplyOptions)
	if got := names(); got != "again" {
		t.Fatalf("listed %q, want the file created since", got)
	}
	apply("", "old", 1800, SubscriberMetadataResponseApplyOptions)
	apply("again", "", 2600, SubscriberMetadataResponseApplyOptions)
	if got := names(); got != "old" {
		t.Fatalf("listed %q, want the changes past the snapshot applied", got)
	}
}

// The cache remembers a removal for as long as it would skip its event as a
// duplicate. Once it does not, the event itself takes the name away.
func TestForgottenRemovalAppliesWhenItArrives(t *testing.T) {
	mc, apply, list, names := removalTestCache(t)
	apply("file", "", 2000, LocalMetadataResponseApplyOptions)
	for i := range recentEventDedupWindow {
		mc.dedupRing.Add(&filer_pb.SubscribeMetadataResponse{Directory: "/other", TsNs: int64(3000 + i)})
	}
	list(1500, nil)

	apply("", "file", 1800, SubscriberMetadataResponseApplyOptions)
	apply("file", "", 2000, SubscriberMetadataResponseApplyOptions)
	if got := names(); got != "" {
		t.Fatalf("listed %q after the removal arrived", got)
	}
}

// A removal that arrives while the directory is listed again waits for the
// build. It still takes a directory's cached children with it, and it still
// keeps an older create off the name.
func TestBuildReplaysRemovalsThatArrivedDuringIt(t *testing.T) {
	mc, apply, list, names := removalTestCache(t)
	ctx := context.Background()
	list(1000, nil, &filer.Entry{FullPath: "/dir/sub", Attr: filer.Attr{Mode: os.ModeDir | 0755}, CommitTsNs: 900})
	child := util.FullPath("/dir/sub/child")
	if err := mc.InsertEntry(ctx, &filer.Entry{FullPath: child}, 950); err != nil {
		t.Fatalf("cache the child: %v", err)
	}

	list(1500, func() {
		if err := mc.ApplyMetadataResponse(ctx, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: 2000, EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "sub", IsDirectory: true},
			NewEntry:      &filer_pb.Entry{Name: "moved", IsDirectory: true, CommitTsNs: 2000, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}},
			NewParentPath: "/dir",
		}}, SubscriberMetadataResponseApplyOptions); err != nil {
			t.Fatalf("rename during the build: %v", err)
		}
	})

	if entry, _, err := mc.FindEntry(ctx, child); err == nil {
		t.Fatalf("%s is still cached after its directory was renamed: %+v", child, entry)
	}
	apply("", "sub", 1800, SubscriberMetadataResponseApplyOptions)
	if got := names(); got != "moved" {
		t.Fatalf("listed %q, want only the new name", got)
	}
}

// Another name's event at the same version, buffered during the build, does
// not stand in for a removal the build does not replay.
func TestBuildRestoresARemovalWhoseVersionABufferedEventShares(t *testing.T) {
	_, apply, list, names := removalTestCache(t)
	apply("file", "", 2000, LocalMetadataResponseApplyOptions)
	list(1500, func() { apply("", "other", 2000, SubscriberMetadataResponseApplyOptions) })

	apply("", "file", 1800, SubscriberMetadataResponseApplyOptions)
	if got := names(); got != "other" {
		t.Fatalf("listed %q, want the removed name kept away", got)
	}
}
