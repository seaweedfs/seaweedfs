package meta_cache

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A directory this mount made is cached from the start, until an event says
// that the cache can be wrong about what it holds.
func TestNewDirectoryStaysCached(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	event := func(tsNs int64, removal bool) *filer_pb.SubscribeMetadataResponse {
		change := &filer_pb.EventNotification{NewEntry: fileEntry("f", 1), NewParentPath: string(dir)}
		if removal {
			change = &filer_pb.EventNotification{OldEntry: fileEntry("f", 1)}
		}
		return &filer_pb.SubscribeMetadataResponse{Directory: string(dir), TsNs: tsNs, EventNotification: change}
	}
	for _, tt := range []struct {
		name    string
		event   *filer_pb.SubscribeMetadataResponse
		options MetadataResponseApplyOptions
		listed  bool
		cached  bool
	}{
		{"a file made in it", event(2000, false), SubscriberMetadataResponseApplyOptions, false, true},
		{"a file made before it", event(500, false), SubscriberMetadataResponseApplyOptions, false, false},
		{"a file removed before it", event(500, true), SubscriberMetadataResponseApplyOptions, false, true},
		{"a file made here, at a filer whose clock is behind", event(500, false), LocalMetadataResponseApplyOptions, false, true},
		{"a file made before it, listed since", event(500, false), SubscriberMetadataResponseApplyOptions, true, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mc, cached, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
			defer mc.Shutdown()
			mc.SetUncacheFn(func(dir util.FullPath) { cached[dir] = false })
			mc.BeginNewDirectory(dir)
			mc.PublishNewDirectory(ctx, dir, 1000, true)
			if tt.listed {
				if err := mc.BeginDirectoryBuild(ctx, dir); err != nil {
					t.Fatal(err)
				}
				if err := mc.CompleteDirectoryBuild(ctx, dir, 1500, nil); err != nil {
					t.Fatal(err)
				}
			}
			if err := mc.ApplyMetadataResponse(ctx, tt.event, tt.options); err != nil {
				t.Fatal(err)
			}
			if got := mc.IsDirectoryCached(dir); got != tt.cached {
				t.Errorf("cached = %v, want %v", got, tt.cached)
			}
		})
	}
}

// The parent of a directory is not cached, and cannot tell that the event of a
// removal is of an earlier directory. The listing of the later one stays.
func TestRemovalTakesTheListingOfItsOwnDirectoryOnly(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	made := func(mc *MetaCache) { mc.PublishNewDirectory(ctx, dir, 1000, true) }
	listed := func(mc *MetaCache) {
		if err := mc.BeginDirectoryBuild(ctx, dir); err != nil {
			t.Fatal(err)
		}
		if err := mc.CompleteDirectoryBuild(ctx, dir, 1000, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, tt := range []struct {
		name   string
		cached func(*MetaCache)
		tsNs   int64
		stays  bool
	}{
		{"removed before it was made", made, 500, true},
		{"removed before it was listed", listed, 500, true},
		{"removed after it was made", made, 2000, false},
		{"removed after it was listed", listed, 2000, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{})
			defer mc.Shutdown()
			tt.cached(mc)
			if err := mc.InsertEntry(ctx, filer.FromPbEntry(string(dir), fileEntry("f", 1)), 1500); err != nil {
				t.Fatal(err)
			}
			if err := mc.ApplyMetadataResponse(ctx, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: tt.tsNs,
				EventNotification: &filer_pb.EventNotification{OldEntry: dirEntry("dir")}}, SubscriberMetadataResponseApplyOptions); err != nil {
				t.Fatal(err)
			}
			if _, _, err := mc.FindEntry(ctx, dir.Child("f")); (err == nil) != tt.stays {
				t.Errorf("the file in it: %v, stays = %v", err, tt.stays)
			}
		})
	}
}

// What is noted of a new directory goes with it.
func TestNewDirectoryIsForgotten(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	for name, end := range map[string]func(*MetaCache){
		"not made": func(mc *MetaCache) {
			mc.BeginNewDirectory(dir)
			mc.AbortNewDirectory(dir)
		},
		"left by the kernel": func(mc *MetaCache) { mc.PurgeDirectoryChildren(dir, nil) },
		"wiped":              func(mc *MetaCache) { _ = mc.DeleteFolderChildren(ctx, dir) },
		"removed": func(mc *MetaCache) {
			_ = mc.ApplyMetadataResponse(ctx, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: 2000,
				EventNotification: &filer_pb.EventNotification{OldEntry: dirEntry("dir")}}, SubscriberMetadataResponseApplyOptions)
		},
	} {
		t.Run(name, func(t *testing.T) {
			mc, _, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
			defer mc.Shutdown()
			if name != "not made" {
				mc.PublishNewDirectory(ctx, dir, 1000, true)
			}
			end(mc)
			if err := mc.BeginDirectoryBuild(ctx, "/other"); err != nil { // after what the apply loop had to do
				t.Fatal(err)
			}
			mc.Lock()
			defer mc.Unlock()
			if len(mc.newDirs)+len(mc.madeDirs) != 0 {
				t.Errorf("still noted: making %v, made %v", mc.newDirs, mc.madeDirs)
			}
		})
	}
}

// The cache still has a file of an earlier directory, at a version above the
// event of the file another mount makes in the new one while it is made here.
func TestNewDirectoryEventUnderAnEarlierVersion(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	mc, cached, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	mc.SetUncacheFn(func(dir util.FullPath) { cached[dir] = false })
	if err := mc.InsertEntry(ctx, filer.FromPbEntry(string(dir), fileEntry("f", 1)), 900); err != nil {
		t.Fatal(err)
	}
	mc.BeginNewDirectory(dir)
	if err := mc.ApplyMetadataResponse(ctx, &filer_pb.SubscribeMetadataResponse{Directory: string(dir), TsNs: 800,
		EventNotification: &filer_pb.EventNotification{NewEntry: fileEntry("f", 1), NewParentPath: string(dir)}}, SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatal(err)
	}
	mc.PublishNewDirectory(ctx, dir, 1000, true)
	if mc.IsDirectoryCached(dir) {
		t.Error("cached without the file another mount made in it")
	}
}

// A listing of the directory runs while this mount makes it: what the listing
// took from the filer stays, and the listing publishes the directory.
func TestNewDirectoryLeavesAListingInFlight(t *testing.T) {
	ctx, dir := context.Background(), util.FullPath("/dir")
	mc, cached, _, _ := newTestMetaCache(t, map[util.FullPath]bool{"/": true})
	defer mc.Shutdown()
	mc.SetUncacheFn(func(dir util.FullPath) { cached[dir] = false })
	mc.BeginNewDirectory(dir)
	if err := mc.BeginDirectoryBuild(ctx, dir); err != nil {
		t.Fatal(err)
	}
	if err := mc.InsertEntry(ctx, filer.FromPbEntry(string(dir), fileEntry("f", 1)), 1100); err != nil {
		t.Fatal(err)
	}
	mc.PublishNewDirectory(ctx, dir, 1000, true)
	if err := mc.CompleteDirectoryBuild(ctx, dir, 1200, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := mc.FindEntry(ctx, dir.Child("f")); err != nil {
		t.Errorf("the file the listing took: %v", err)
	}
	if !mc.IsDirectoryCached(dir) {
		t.Error("not cached after the listing")
	}
}
