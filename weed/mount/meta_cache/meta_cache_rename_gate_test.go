package meta_cache

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A rename stamps its source and takes the name away at the same log position,
// so the removal arrives at exactly the version the source already records.
// Read as a write that is already reflected, it was dropped and the source
// stayed visible next to the destination.
func TestRenameRemovesSourceAtItsOwnVersion(t *testing.T) {
	const version = 1787761708173717200

	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/dir": true})
	defer mc.Shutdown()
	ctx := context.Background()

	write := func(name string, tsNs int64) *filer_pb.SubscribeMetadataResponse {
		return &filer_pb.SubscribeMetadataResponse{
			Directory: "/dir",
			EventNotification: &filer_pb.EventNotification{
				NewEntry: &filer_pb.Entry{
					Name:       name,
					Attributes: &filer_pb.FuseAttributes{Crtime: 1, Mtime: 1, FileMode: 0100644, FileSize: 3},
				},
			},
			TsNs: tsNs,
		}
	}
	for _, event := range []*filer_pb.SubscribeMetadataResponse{write("src", version), write("dst", version-1000)} {
		if err := mc.ApplyMetadataResponseOwned(ctx, event, LocalMetadataResponseApplyOptions); err != nil {
			t.Fatalf("seed %s: %v", event.EventNotification.NewEntry.Name, err)
		}
	}

	rename := &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		EventNotification: &filer_pb.EventNotification{
			OldEntry: &filer_pb.Entry{Name: "src"},
			NewEntry: &filer_pb.Entry{
				Name:       "dst",
				Attributes: &filer_pb.FuseAttributes{Crtime: 1, Mtime: 1, FileMode: 0100644, FileSize: 3},
			},
			NewParentPath: "/dir",
		},
		TsNs: version,
	}
	if err := mc.ApplyMetadataResponseOwned(ctx, rename, LocalMetadataResponseApplyOptions); err != nil {
		t.Fatalf("rename: %v", err)
	}

	if entry, _, err := mc.FindEntry(ctx, "/dir/src"); err == nil && entry != nil {
		t.Error("the renamed-away source is still cached")
	}
	if entry, _, err := mc.FindEntry(ctx, "/dir/dst"); err != nil || entry == nil {
		t.Errorf("the rename destination is missing: %v", err)
	}
}

// A removal older than the entry's record is still stale and must not apply:
// the record describes a write the removal never saw.
func TestRemovalOlderThanTheRecordStillFences(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/dir": true})
	defer mc.Shutdown()
	ctx := context.Background()

	if err := mc.ApplyMetadataResponseOwned(ctx, &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		EventNotification: &filer_pb.EventNotification{
			NewEntry: &filer_pb.Entry{
				Name:       "file",
				Attributes: &filer_pb.FuseAttributes{Crtime: 1, Mtime: 1, FileMode: 0100644, FileSize: 3},
			},
		},
		TsNs: 2000,
	}, LocalMetadataResponseApplyOptions); err != nil {
		t.Fatalf("seed: %v", err)
	}

	if err := mc.ApplyMetadataResponseOwned(ctx, &filer_pb.SubscribeMetadataResponse{
		Directory:         "/dir",
		EventNotification: &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: "file"}},
		TsNs:              1000,
	}, LocalMetadataResponseApplyOptions); err != nil {
		t.Fatalf("stale removal: %v", err)
	}

	if entry, _, err := mc.FindEntry(ctx, "/dir/file"); err != nil || entry == nil {
		t.Errorf("a removal older than the entry's record deleted it: %v", err)
	}
}

// A removal built from what the cache held, with no log position to gate it,
// is checked against the entry there again as it applies: a file an event
// queued ahead of it put at the name since stays.
func TestRemovalLeavesAFilePutAtTheNameSince(t *testing.T) {
	mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/dir": true})
	defer mc.Shutdown()
	ctx := context.Background()

	file := func(mtimeNs int32) *filer_pb.Entry {
		return &filer_pb.Entry{
			Name:       "src",
			Attributes: &filer_pb.FuseAttributes{Crtime: 1, Mtime: 1, MtimeNs: mtimeNs, FileMode: 0100644, FileSize: 3, Inode: 42},
		}
	}
	source, other := file(1), file(2)
	removal := func() error {
		options := LocalMetadataResponseApplyOptions
		options.OldEntryIs = func(cached *filer_pb.Entry) bool {
			return cached.GetAttributes().GetMtimeNs() == source.Attributes.MtimeNs
		}
		return mc.ApplyMetadataResponseOwned(ctx, &filer_pb.SubscribeMetadataResponse{
			Directory:         "/dir",
			EventNotification: &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: "src"}},
		}, options)
	}
	put := func(entry *filer_pb.Entry, tsNs int64) {
		t.Helper()
		if err := mc.ApplyMetadataResponse(ctx, &filer_pb.SubscribeMetadataResponse{
			Directory:         "/dir",
			TsNs:              tsNs,
			EventNotification: &filer_pb.EventNotification{NewEntry: entry, NewParentPath: "/dir"},
		}, SubscriberMetadataResponseApplyOptions); err != nil {
			t.Fatalf("put %s: %v", entry.Name, err)
		}
	}

	put(source, 5000)
	put(other, 6000)
	if err := removal(); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if entry, _, err := mc.FindEntry(ctx, "/dir/src"); err != nil || entry == nil {
		t.Fatalf("the removal took the file put at the name since: %v", err)
	} else if entry.Attr.Mtime.Nanosecond() != int(other.Attributes.MtimeNs) {
		t.Fatalf("/dir/src has mtime ns %d, want the other file's %d", entry.Attr.Mtime.Nanosecond(), other.Attributes.MtimeNs)
	}

	put(source, 7000)
	if err := removal(); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if entry, _, err := mc.FindEntry(ctx, "/dir/src"); err == nil && entry != nil {
		t.Fatal("the removal left the file it names in place")
	}
}

// TestBufferedRemovalLeavesAFilePutAtTheNameSince: a removal checked by
// OldEntryIs that arrives while its directory is listed is buffered, and the
// listing can put another file at the name before the build replays it. The
// replay, and the wipe of a rebuild before it, check the entry they find
// there, and a removal they give up reaches no handle at the name.
func TestBufferedRemovalLeavesAFilePutAtTheNameSince(t *testing.T) {
	for _, tc := range []struct {
		desc      string
		wipe      bool
		removalTs int64
		snapshot  int64
	}{
		{"unstamped, unversioned listing", false, 0, 0},
		{"unstamped, versioned listing", false, 0, 9000},
		{"stamped, covered by the listing", false, 5000, 9000},
		{"unstamped, during the wipe", true, 0, 0},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			for _, listed := range []string{"source", "other"} {
				mc, _, _, invalidations := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
				defer mc.Shutdown()
				ctx := context.Background()

				entry := func(mtimeNs int32) *filer.Entry {
					return &filer.Entry{FullPath: "/dir/src", Attr: filer.Attr{Crtime: time.Unix(1, 0), Mtime: time.Unix(1, int64(mtimeNs)), Mode: 0100644, FileSize: 3, Inode: 42}}
				}
				const sourceMtimeNs = 1
				put := entry(sourceMtimeNs)
				if listed == "other" {
					put = entry(2)
				}

				var finishWipe func()
				if tc.wipe {
					mc.SetPinnedChildFn(pinInode42)
					finishWipe = midRebuildWipe(t, mc)
					if err := mc.InsertEntry(ctx, put, 0); err != nil {
						t.Fatalf("insert placeholder: %v", err)
					}
				} else if err := mc.BeginDirectoryBuild(ctx, "/dir"); err != nil {
					t.Fatalf("begin build: %v", err)
				}

				options := LocalMetadataResponseApplyOptions
				options.OldEntryIs = func(cached *filer_pb.Entry) bool {
					return cached.GetAttributes().GetMtimeNs() == sourceMtimeNs
				}
				if err := mc.ApplyMetadataResponseOwned(ctx, &filer_pb.SubscribeMetadataResponse{
					Directory:         "/dir",
					TsNs:              tc.removalTs,
					EventNotification: &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: "src"}},
				}, options); err != nil {
					t.Fatalf("remove: %v", err)
				}
				if tc.wipe {
					finishWipe()
				} else if err := mc.doBatchInsertEntries(ctx, []*filer.Entry{put}); err != nil {
					t.Fatalf("listing insert: %v", err)
				}

				mc.WaitForEntryInvalidations()
				invalidatedBefore := len(invalidations.paths())
				if err := mc.CompleteDirectoryBuild(ctx, "/dir", tc.snapshot, nil); err != nil {
					t.Fatalf("complete build: %v", err)
				}
				mc.WaitForEntryInvalidations()

				found, _, _ := mc.FindEntry(ctx, "/dir/src")
				switch {
				case listed == "other" && found == nil:
					t.Fatal("the removal took the file put at the name since")
				case listed == "other":
					for _, path := range invalidations.paths()[invalidatedBefore:] {
						if path == "/dir/src" {
							t.Errorf("the build invalidated %s for a removal it gave up", path)
						}
					}
				case found != nil && tc.removalTs == 0:
					t.Fatal("the removal left the file it names in place")
				}
			}
		})
	}
}

// A file put at the name between the replay's check of a buffered removal and
// its apply is refused by the apply, and the build must not then report it
// removed.
func TestBufferedRemovalRefusedAsItAppliesInvalidatesNothing(t *testing.T) {
	mc, _, _, invalidations := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	ctx := context.Background()

	entry := func(mtimeNs int32) *filer.Entry {
		return &filer.Entry{FullPath: "/dir/src", Attr: filer.Attr{Crtime: time.Unix(1, 0), Mtime: time.Unix(1, int64(mtimeNs)), Mode: 0100644, FileSize: 3, Inode: 42}}
	}
	const sourceMtimeNs, otherMtimeNs = 1, 2
	if err := mc.BeginDirectoryBuild(ctx, "/dir"); err != nil {
		t.Fatalf("begin build: %v", err)
	}
	replaced := false
	options := LocalMetadataResponseApplyOptions
	options.OldEntryIs = func(cached *filer_pb.Entry) bool {
		if cached.GetAttributes().GetMtimeNs() != sourceMtimeNs {
			return false
		}
		if !replaced {
			replaced = true
			if err := mc.localStore.InsertEntry(ctx, entry(otherMtimeNs)); err != nil {
				t.Errorf("put the other file: %v", err)
			}
		}
		return true
	}
	if err := mc.ApplyMetadataResponseOwned(ctx, &filer_pb.SubscribeMetadataResponse{
		Directory:         "/dir",
		EventNotification: &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: "src"}},
	}, options); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if err := mc.doBatchInsertEntries(ctx, []*filer.Entry{entry(sourceMtimeNs)}); err != nil {
		t.Fatalf("listing insert: %v", err)
	}

	mc.WaitForEntryInvalidations()
	invalidatedBefore := len(invalidations.paths())
	if err := mc.CompleteDirectoryBuild(ctx, "/dir", 0, nil); err != nil {
		t.Fatalf("complete build: %v", err)
	}
	mc.WaitForEntryInvalidations()

	if !replaced {
		t.Fatal("the replay never checked the removal's source")
	}
	if found, _, _ := mc.FindEntry(ctx, "/dir/src"); found == nil || found.Attr.Mtime.Nanosecond() != otherMtimeNs {
		t.Fatalf("the removal took the file put at the name since: %+v", found)
	}
	for _, path := range invalidations.paths()[invalidatedBefore:] {
		if path == "/dir/src" {
			t.Errorf("the build invalidated %s for a removal its apply refused", path)
		}
	}
}

// A rename's second response takes the source away again, by its name alone, at
// a later position than the first. The cache still knows where the file went. A
// removal that says which file it took is recorded as it is.
func TestSecondRemovalKeepsWhereTheFileWent(t *testing.T) {
	file := func(name string, inode uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Inode: inode, Crtime: 1, FileMode: 0100644}}
	}
	for _, tc := range []struct {
		name      string
		moved     *filer_pb.Entry
		removed   *filer_pb.Entry
		tsNs      int64
		renamedTo util.FullPath
		inode     uint64
	}{
		{name: "by name, at the same position", removed: &filer_pb.Entry{Name: "a"}, tsNs: 200, renamedTo: "/dst/b", inode: 77},
		{name: "by name, later", removed: &filer_pb.Entry{Name: "a"}, tsNs: 300, renamedTo: "/dst/b", inode: 77},
		{name: "another file", removed: file("a", 88), tsNs: 300, inode: 88},
		{name: "a hard link", removed: &filer_pb.Entry{Name: "a", HardLinkId: []byte("link")}, tsNs: 300},
		{name: "a hard link moved, by name later", moved: &filer_pb.Entry{Name: "b", HardLinkId: []byte("link"), Attributes: &filer_pb.FuseAttributes{Inode: 77, Crtime: 1, FileMode: 0100644}}, removed: &filer_pb.Entry{Name: "a"}, tsNs: 300, renamedTo: "/dst/b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true, "/src": true, "/dst": true})
			defer mc.Shutdown()
			ctx := context.Background()
			moved := tc.moved
			if moved == nil {
				moved = file("b", 77)
			}
			for _, event := range []*filer_pb.SubscribeMetadataResponse{
				{Directory: "/src", TsNs: 100, EventNotification: &filer_pb.EventNotification{NewEntry: file("a", 77)}},
				{Directory: "/src", TsNs: 200, EventNotification: &filer_pb.EventNotification{
					OldEntry: &filer_pb.Entry{Name: "a"}, NewEntry: moved, NewParentPath: "/dst",
				}},
				{Directory: "/src", TsNs: tc.tsNs, EventNotification: &filer_pb.EventNotification{OldEntry: tc.removed}},
			} {
				if err := mc.ApplyMetadataResponse(ctx, event, LocalMetadataResponseApplyOptions); err != nil {
					t.Fatalf("apply the event at %d: %v", event.TsNs, err)
				}
			}
			removal, removed := mc.RemovedSince(ctx, "/src/a", tc.tsNs)
			if !removed || removal.RenamedTo != tc.renamedTo || removal.FileInode() != tc.inode {
				t.Errorf("removal at /src/a = %+v, %v, want inode %d renamed to %q", removal, removed, tc.inode, tc.renamedTo)
			}
		})
	}
}
