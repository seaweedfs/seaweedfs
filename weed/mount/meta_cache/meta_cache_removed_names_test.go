package meta_cache

import (
	"context"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// removalTestCache returns a cache of /dir, which is not cached yet, and the
// steps the tests of removals share.
func removalTestCache(t *testing.T) (mc *MetaCache, apply func(oldName, newName string, tsNs int64, options MetadataResponseApplyOptions), list func(snapshotTsNs int64, entries ...*filer.Entry), names func() string) {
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
	list = func(snapshotTsNs int64, entries ...*filer.Entry) {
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
// of the file can then arrive after the directory was listed without it.
func TestBuildKeepsOlderEventsOffNamesRemovedBeforeIt(t *testing.T) {
	moved := &filer.Entry{FullPath: "/dir/moved", CommitTsNs: 2000}
	for _, tc := range []struct {
		name    string
		newName string
		listed  []*filer.Entry
		evicted bool // the directory was cached when the name went, and dropped since
	}{
		{name: "deleted"},
		{name: "renamed", newName: "moved", listed: []*filer.Entry{moved}},
		{name: "deleted, then evicted", evicted: true},
		{name: "renamed, then evicted", newName: "moved", listed: []*filer.Entry{moved}, evicted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mc, apply, list, names := removalTestCache(t)
			if tc.evicted {
				list(1000)
			}
			apply("file", tc.newName, 2000, LocalMetadataResponseApplyOptions)
			if tc.evicted {
				if err := mc.DeleteFolderChildren(context.Background(), "/dir"); err != nil {
					t.Fatalf("evict: %v", err)
				}
			}
			list(1500, tc.listed...)

			apply("", "file", 1800, SubscriberMetadataResponseApplyOptions)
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
	list(1500, &filer.Entry{FullPath: "/dir/again", CommitTsNs: 2200})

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
	list(1500)

	apply("", "file", 1800, SubscriberMetadataResponseApplyOptions)
	apply("file", "", 2000, SubscriberMetadataResponseApplyOptions)
	if got := names(); got != "" {
		t.Fatalf("listed %q after the removal arrived", got)
	}
}
