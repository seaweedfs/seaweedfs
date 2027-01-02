//go:build !freebsd

package mount

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	hpb "github.com/seaweedfs/seaweedfs/weed/pb/mount_handover_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

const peerSignature = 99

func fileOfPeer(inode uint64, mtime int64) *filer_pb.Entry {
	return &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{Inode: inode, FileMode: 0o644, Crtime: 200, Mtime: mtime, Ctime: mtime}}
}

func deliverInDir(t *testing.T, wfs *WFS, signature int32, event *filer_pb.EventNotification) {
	t.Helper()
	event.Signatures = []int32{signature}
	deliverPeerDelete(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: time.Now().UnixNano(), EventNotification: event})
}

func movedSince(attr fuse.Attr, t time.Time) bool {
	return !time.Unix(int64(attr.Ctime), int64(attr.Ctimensec)).Before(t) && attr.Mtime == attr.Ctime && attr.Mtimensec == attr.Ctimensec
}

// An NFS client keeps the listing of a directory until the directory's times
// move, so with -nfsExport they move when another client changes which files
// the directory has, and only then.
func TestPeerChangeMovesDirectoryTimesWithNfsExport(t *testing.T) {
	for _, tc := range []struct {
		name      string
		nfsExport bool
		event     *filer_pb.EventNotification
		own       bool
		moves     bool
	}{
		{"create", true, &filer_pb.EventNotification{NewEntry: fileOfPeer(7, 200)}, false, true},
		{"delete", true, &filer_pb.EventNotification{OldEntry: fileOfPeer(7, 200)}, false, true},
		{"rename away", true, &filer_pb.EventNotification{OldEntry: fileOfPeer(7, 200), NewEntry: fileOfPeer(7, 200), NewParentPath: "/other"}, false, true},
		{"another file at the name", true, &filer_pb.EventNotification{OldEntry: fileOfPeer(7, 200), NewEntry: fileOfPeer(8, 300), NewParentPath: "/dir"}, false, true},
		{"write", true, &filer_pb.EventNotification{OldEntry: fileOfPeer(7, 200), NewEntry: fileOfPeer(7, 300), NewParentPath: "/dir"}, false, false},
		{"own create", true, &filer_pb.EventNotification{NewEntry: fileOfPeer(7, 200)}, true, false},
		{"create without the flag", false, &filer_pb.EventNotification{NewEntry: fileOfPeer(7, 200)}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, _, dir := newDirTimesWFS(t)
			wfs.option.NfsExport = tc.nfsExport
			wfs.inodeToPath.MarkChildrenCached(util.FullPath("/dir"))
			signature := int32(peerSignature)
			if tc.own {
				signature = wfs.signature
			}
			before := time.Now()
			deliverInDir(t, wfs, signature, tc.event)
			if attr := dirAttr(t, wfs, dir); movedSince(attr, before) != tc.moves {
				t.Fatalf("the directory shows mtime %d ctime %d after the event at %d, want moved %v", attr.Mtime, attr.Ctime, before.Unix(), tc.moves)
			}
		})
	}
}

// The NFS server's kernel drops a directory under memory pressure while clients
// keep its listing. They must find the times of a change made before that, or
// meanwhile, when they come back.
func TestPeerChangeShowsAfterTheKernelForgotTheDirectory(t *testing.T) {
	for _, changeFirst := range []bool{true, false} {
		name := "changed while forgotten"
		if changeFirst {
			name = "changed before"
		}
		t.Run(name, func(t *testing.T) {
			wfs, _, dir := newDirTimesWFS(t)
			wfs.option.NfsExport = true
			before := time.Now()
			if changeFirst {
				deliverInDir(t, wfs, peerSignature, &filer_pb.EventNotification{NewEntry: fileOfPeer(7, 200)})
			}
			wfs.Forget(dir, 1)
			if wfs.inodeToPath.HasInode(dir) {
				t.Fatal("the directory is still held")
			}
			if !changeFirst {
				deliverInDir(t, wfs, peerSignature, &filer_pb.EventNotification{NewEntry: fileOfPeer(7, 200)})
			}
			again := wfs.inodeToPath.Lookup(util.FullPath("/dir"), 100, true, false, dir, true)
			if attr := dirAttr(t, wfs, again); !movedSince(attr, before) {
				t.Fatalf("the directory shows mtime %d ctime %d, want the change at %d", attr.Mtime, attr.Ctime, before.Unix())
			}
		})
	}
}

func TestPeerChangeOfForgottenDirectoryFollowsItsRename(t *testing.T) {
	wfs, fake, dir := newDirTimesWFS(t)
	wfs.option.NfsExport = true
	stored, _ := storedDir(fake)
	before := time.Now()
	wfs.Forget(dir, 1)
	deliverInDir(t, wfs, peerSignature, &filer_pb.EventNotification{NewEntry: fileOfPeer(7, 200)})
	moved := proto.Clone(stored).(*filer_pb.Entry)
	moved.Name = "moved"
	deliverPeerDelete(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: time.Now().UnixNano(), EventNotification: &filer_pb.EventNotification{
		OldEntry: stored, NewEntry: moved, NewParentPath: "/", Signatures: []int32{peerSignature},
	}})
	again := wfs.inodeToPath.Lookup(util.FullPath("/moved"), 100, true, false, dir, true)
	if attr := dirAttr(t, wfs, again); !movedSince(attr, before) {
		t.Fatalf("the renamed directory shows mtime %d ctime %d, want the change at %d", attr.Mtime, attr.Ctime, before.Unix())
	}
}

func TestPeerChangeFollowsARenameMadeHere(t *testing.T) {
	create := &filer_pb.EventNotification{NewEntry: fileOfPeer(7, 200)}
	late := func(t *testing.T, wfs *WFS, tsNs int64) {
		deliverPeerDelete(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: tsNs, EventNotification: &filer_pb.EventNotification{
			NewEntry: fileOfPeer(7, 200), Signatures: []int32{peerSignature},
		}})
	}
	for name, tc := range map[string]struct {
		before func(t *testing.T, wfs *WFS, dir uint64)
		after  func(t *testing.T, wfs *WFS, dir uint64, beforeRename int64)
	}{
		"held again": {before: func(t *testing.T, wfs *WFS, dir uint64) {
			wfs.Forget(dir, 1)
			deliverInDir(t, wfs, peerSignature, create)
			wfs.inodeToPath.Lookup(util.FullPath("/dir"), 100, true, false, dir, true)
		}},
		"forgotten": {before: func(t *testing.T, wfs *WFS, dir uint64) {
			wfs.Forget(dir, 1)
			deliverInDir(t, wfs, peerSignature, create)
		}, after: func(t *testing.T, wfs *WFS, dir uint64, _ int64) {
			wfs.inodeToPath.Lookup(util.FullPath("/moved"), 100, true, false, dir, true)
		}},
		"its event comes after": {after: func(t *testing.T, wfs *WFS, _ uint64, beforeRename int64) {
			late(t, wfs, beforeRename)
		}},
		"its event comes after the name is used again": {after: func(t *testing.T, wfs *WFS, dir uint64, beforeRename int64) {
			again := wfs.inodeToPath.Lookup(util.FullPath("/dir"), 300, true, false, dir+1, true)
			late(t, wfs, beforeRename)
			if at, moved := wfs.dirMtimeOverlay(again); moved {
				t.Fatalf("the directory made at the old name shows a change at %v", at)
			}
		}},
		"its event comes after a second such rename": {after: func(t *testing.T, wfs *WFS, dir uint64, beforeRename int64) {
			wfs.inodeToPath.Lookup(util.FullPath("/dir"), 300, true, false, dir+1, true)
			renamedHere(t, wfs, "/dir", "/moved2", dir+1, true)
			late(t, wfs, beforeRename)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			wfs, _, dir := newDirTimesWFS(t)
			wfs.option.NfsExport = true
			start := time.Now()
			if tc.before != nil {
				tc.before(t, wfs, dir)
			}
			beforeRename := time.Now().UnixNano()
			renamedHere(t, wfs, "/dir", "/moved", dir, true)
			if tc.after != nil {
				tc.after(t, wfs, dir, beforeRename)
			}
			moved, found := wfs.inodeToPath.GetInode("/moved")
			if !found {
				t.Fatal("the directory is not at its new name")
			}
			if attr := dirAttr(t, wfs, moved); !movedSince(attr, start) {
				t.Fatalf("the renamed directory shows mtime %d ctime %d, want the change at %d", attr.Mtime, attr.Ctime, start.Unix())
			}
		})
	}
}

func checkPeerDirTimes(t *testing.T, wfs *WFS, want map[util.FullPath]time.Time) {
	t.Helper()
	wfs.dirMtimeMu.Lock()
	defer wfs.dirMtimeMu.Unlock()
	if !maps.EqualFunc(wfs.peerDirTimes, want, time.Time.Equal) {
		t.Fatalf("times kept by path: %v, want %v", wfs.peerDirTimes, want)
	}
}

func TestPeerChangeFollowsARenameWhoseAnswerWasLost(t *testing.T) {
	wfs, _, _ := newLostDirRename(t, 2)
	at := time.Now()
	wfs.peerDirTimes = map[util.FullPath]time.Time{"/tmp": at, "/tmp/sub": at, "/tmp/forgotten": at, "/tmp2": at}
	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK: the first attempt moved the directory", code)
	}
	checkPeerDirTimes(t, wfs, map[util.FullPath]time.Time{"/final": at, "/final/sub": at, "/final/forgotten": at, "/tmp2": at})
}

func TestLatePeerChangeFollowsARenameWhoseAnswerWasLost(t *testing.T) {
	for _, forgotten := range []bool{false, true} {
		store := newLostRenameStore()
		fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
		fake.lose.Store(1)
		source := lostRenameDir("tmp", lostRenameInode)
		source.CommitTsNs = 5000
		wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, source)
		wfs.filerCallTimeout = replayLookupTimeout
		wfs.option.NfsExport = true
		wfs.inodeToPath.RetainForgotten(nfsExportForgottenInodes)
		wireLostRenameView(t, wfs, nil, source)
		if forgotten {
			wfs.Forget(lostRenameInode, 1)
		}
		if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
			t.Fatalf("forgotten %v: rename = %v, want OK: the move landed", forgotten, code)
		}
		start := time.Now()
		deliverPeerDelete(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/tmp", TsNs: 4000, EventNotification: &filer_pb.EventNotification{
			NewEntry: fileOfPeer(7, 200), Signatures: []int32{peerSignature},
		}})
		inode := wfs.inodeToPath.Lookup(util.FullPath("/final"), 100, true, false, lostRenameInode, true)
		if at, moved := wfs.dirMtimeOverlay(inode); !moved || at.Before(start) {
			t.Fatalf("forgotten %v: the renamed directory shows a change at %v, want one since %v", forgotten, at, start)
		}
	}
}

// Another client renames the directory again before the replay.
func TestPeerChangeFollowsALaterRenameAfterALostAnswer(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	source := lostRenameDir("tmp", lostRenameInode)
	source.CommitTsNs = 5000
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, source)
	wfs.filerCallTimeout = replayLookupTimeout
	wireLostRenameView(t, wfs, nil, source)
	var once sync.Once
	fake.afterLookup = func(r *filer_pb.LookupDirectoryEntryRequest) {
		if r.Name != "final" {
			return
		}
		once.Do(func() {
			elsewhere := lostRenameDir("elsewhere", lostRenameInode)
			elsewhere.CommitTsNs = 6000
			if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: 6000, EventNotification: &filer_pb.EventNotification{
				OldEntry: lostRenameDir("final", lostRenameInode), NewEntry: elsewhere, NewParentPath: "/", Signatures: []int32{peerSignature},
			}}, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
				t.Errorf("apply the other client's rename: %v", err)
			}
			wfs.metaCache.WaitForEntryInvalidations()
		})
	}
	at := time.Now()
	wfs.peerDirTimes = map[util.FullPath]time.Time{"/tmp": at}
	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Fatalf("rename = %v, want OK: the move landed", code)
	}
	wfs.metaCache.WaitForEntryInvalidations()
	checkPeerDirTimes(t, wfs, map[util.FullPath]time.Time{"/elsewhere": at})
}

// The directory's stored times can be from a filer whose clock is ahead.
func TestPeerChangeMovesDirectoryTimesOfAFilerClockAhead(t *testing.T) {
	wfs, fake, dir := newDirTimesWFS(t)
	wfs.option.NfsExport = true
	filerNow := time.Now().Add(time.Hour)
	entry, _ := storedDir(fake)
	entry.Attributes.Mtime, entry.Attributes.Ctime = filerNow.Unix(), filerNow.Unix()
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", entry), 2); err != nil {
		t.Fatal(err)
	}
	changed := filerNow.Add(time.Second)
	deliverPeerDelete(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: changed.UnixNano(), EventNotification: &filer_pb.EventNotification{
		NewEntry: fileOfPeer(7, 200), Signatures: []int32{peerSignature},
	}})
	if attr := dirAttr(t, wfs, dir); !movedSince(attr, changed) {
		t.Fatalf("the directory shows mtime %d ctime %d, want the change at %d", attr.Mtime, attr.Ctime, changed.Unix())
	}
}

func TestOwnChangeAfterAPeerChangeFromAClockAhead(t *testing.T) {
	for _, writeback := range []bool{false, true} {
		wfs, _, dir := newDirTimesWFS(t)
		wfs.option.NfsExport = true
		wfs.option.WritebackCache = writeback
		ahead := time.Now().Add(time.Hour)
		deliverPeerDelete(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: ahead.UnixNano(), EventNotification: &filer_pb.EventNotification{
			NewEntry: fileOfPeer(7, 200), Signatures: []int32{peerSignature},
		}})
		last := ahead
		for change := 1; change <= 3; change++ {
			wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
			attr := dirAttr(t, wfs, dir)
			if !movedSince(attr, last.Add(1)) {
				t.Fatalf("writeback %v: after change %d the directory shows mtime %d.%09d, want it past %d.%09d", writeback, change, attr.Mtime, attr.Mtimensec, last.Unix(), last.Nanosecond())
			}
			last = time.Unix(int64(attr.Mtime), int64(attr.Mtimensec))
			if !writeback {
				saveDirTimesNow(t, wfs)
				if attr := dirAttr(t, wfs, dir); !movedSince(attr, last) {
					t.Fatalf("after save %d, the directory shows mtime %d.%09d", change, attr.Mtime, attr.Mtimensec)
				}
			}
		}
	}
}

func TestRootTimesTellChangesWithinASecondApart(t *testing.T) {
	wfs, _, _ := newDirTimesWFS(t)
	first := dirAttr(t, wfs, 1)
	time.Sleep(2 * time.Millisecond)
	if second := dirAttr(t, wfs, 1); !movedSince(second, time.Unix(int64(first.Mtime), int64(first.Mtimensec)+1)) {
		t.Fatalf("the root shows mtime %d.%09d, then %d.%09d", first.Mtime, first.Mtimensec, second.Mtime, second.Mtimensec)
	}
}

// A file added while no mount ran, or just before, has no event here. An NFS
// client that has the listing from before must still find other times.
func TestDirectoryTimesAreNotFromBeforeTheMountStarted(t *testing.T) {
	wfs, fake, dir := newDirTimesWFS(t)
	wfs.option.NfsExport = true
	started := time.Now()
	wfs.dirTimesFrom = started
	if attr := dirAttr(t, wfs, dir); !movedSince(attr, started) {
		t.Fatalf("the directory shows mtime %d ctime %d, want the start at %d", attr.Mtime, attr.Ctime, started.Unix())
	}

	in := &fuse.SetAttrIn{}
	in.NodeId, in.Valid, in.Mode = dir, fuse.FATTR_MODE, 0o700
	if status := wfs.SetAttr(nil, in, &fuse.AttrOut{}); status != fuse.OK {
		t.Fatalf("chmod: %v", status)
	}
	if stored, _ := storedDir(fake); stored.Attributes.Mtime != 100 {
		t.Fatalf("the chmod saved mtime %d, want the 100 of the last change", stored.Attributes.Mtime)
	}
	if attr := dirAttr(t, wfs, dir); time.Unix(int64(attr.Ctime), int64(attr.Ctimensec)).Before(started) {
		t.Fatalf("after the chmod the directory shows ctime %d", attr.Ctime)
	}

	before := dirAttr(t, wfs, dir)
	deliverInDir(t, wfs, peerSignature, &filer_pb.EventNotification{NewEntry: fileOfPeer(7, 200)})
	if attr := dirAttr(t, wfs, dir); !movedSince(attr, time.Unix(int64(before.Ctime), int64(before.Ctimensec)+1)) {
		t.Fatalf("the directory shows mtime %d ctime %d after another client's change", attr.Mtime, attr.Ctime)
	}
}

func TestOwnChangeMovesPastTheStartOfTheMount(t *testing.T) {
	wfs, _, dir := newDirTimesWFS(t)
	wfs.option.NfsExport = true
	wfs.dirTimesFrom = time.Now().Add(time.Hour) // the clock was set back since
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	if attr := dirAttr(t, wfs, dir); !movedSince(attr, wfs.dirTimesFrom.Add(1)) {
		t.Fatalf("the directory shows mtime %d ctime %d, want it past %d", attr.Mtime, attr.Ctime, wfs.dirTimesFrom.Unix())
	}
}

// With a monotonic clock reading, a time after the clock was set back compares
// as later than one it shows before.
func TestDirectoryTimesCompareByTheWallClock(t *testing.T) {
	wfs, _, dir := newDirTimesWFS(t)
	wfs.option.NfsExport = true
	wfs.option.WritebackCache = true
	check := func(what string, at time.Time) {
		t.Helper()
		if at.IsZero() || at != at.Round(0) {
			t.Errorf("%s is %v, want a time without a monotonic reading", what, at)
		}
	}
	wfs.touchDirForPeer(util.FullPath("/dir"), 0)
	check("a peer's change", wfs.dirMtimeMap[dir])
	clear(wfs.dirMtimeMap)
	wfs.touchDirMtimeCtimeBest(util.FullPath("/dir"))
	check("an own change", wfs.dirMtimeMap[dir])
	wfs.startDirTimes()
	check("the start of the mount", wfs.dirTimesFrom)
}

// The process that takes a mount over serves it before its background tasks start.
func TestDirectoryTimesStartWithTheTakeover(t *testing.T) {
	wfs, _, dir := newDirTimesWFS(t)
	wfs.option.NfsExport = true
	started := time.Now()
	wfs.importOverlays(&handoverImport{identity: &hpb.Identity{}})
	if attr := dirAttr(t, wfs, dir); !movedSince(attr, started) {
		t.Fatalf("the directory shows mtime %d ctime %d, want the takeover at %d", attr.Mtime, attr.Ctime, started.Unix())
	}
}

func TestPeerChangeAfterAnotherFromAClockAhead(t *testing.T) {
	for _, forgotten := range []bool{false, true} {
		wfs, _, dir := newDirTimesWFS(t)
		wfs.option.NfsExport = true
		if forgotten {
			wfs.Forget(dir, 1)
		}
		shown := time.Now().Add(time.Hour)
		wfs.touchDirForPeer(util.FullPath("/dir"), shown.UnixNano())
		for change := 1; change <= 2; change++ {
			wfs.touchDirForPeer(util.FullPath("/dir"), time.Now().UnixNano())
			inode := wfs.inodeToPath.Lookup(util.FullPath("/dir"), 100, true, false, dir, true)
			attr := dirAttr(t, wfs, inode)
			if !movedSince(attr, shown.Add(1)) {
				t.Fatalf("forgotten %v: after change %d the directory shows mtime %d.%09d, want it past %d.%09d", forgotten, change, attr.Mtime, attr.Mtimensec, shown.Unix(), shown.Nanosecond())
			}
			shown = time.Unix(int64(attr.Mtime), int64(attr.Mtimensec))
			if forgotten {
				wfs.Forget(inode, 1)
			}
		}
	}
}

// The late event comes between noteDirRename and MovePath, while the new name
// is still that of the directory the rename replaces.
func TestLatePeerChangeWhileItsDirectoryReplacesAnother(t *testing.T) {
	wfs, _, dir := newDirTimesWFS(t)
	wfs.option.NfsExport = true
	from, to := util.FullPath("/dir"), util.FullPath("/replaced")
	wfs.inodeToPath.Lookup(to, 100, true, false, 0, true)
	start := time.Now()
	wfs.noteDirRename(from, to, start.UnixNano())
	wfs.touchDirForPeer(from, start.UnixNano()-1)
	wfs.movePeerDirTime(from, to)
	wfs.inodeToPath.MovePath(from, to, dir)
	if at, moved := wfs.dirMtimeOverlay(dir); !moved || at.Before(start) {
		t.Fatalf("the renamed directory shows a change at %v, want one since %v", at, start)
	}
}

// As above, when the renamed directory shows a time from a clock ahead already.
func TestLatePeerChangeWhileARenameMovesATimeFromAClockAhead(t *testing.T) {
	for _, forgotten := range []bool{false, true} {
		wfs, _, dir := newDirTimesWFS(t)
		wfs.option.NfsExport = true
		if forgotten {
			wfs.Forget(dir, 1)
		}
		from, to := util.FullPath("/dir"), util.FullPath("/moved")
		shown := time.Now().Add(time.Hour)
		wfs.touchDirForPeer(from, shown.UnixNano())
		renamedAt := time.Now().UnixNano()
		wfs.noteDirRename(from, to, renamedAt)
		wfs.touchDirForPeer(from, renamedAt-1)
		wfs.movePeerDirTime(from, to)
		wfs.inodeToPath.MovePath(from, to, dir)
		inode := wfs.inodeToPath.Lookup(to, 100, true, false, dir, true)
		if at, _ := wfs.dirMtimeOverlay(inode); !at.After(shown) {
			t.Fatalf("forgotten %v: the renamed directory shows a change at %v, want it past %v", forgotten, at, shown)
		}
	}
}

// More directories changed than there is room for their times.
func TestPeerChangesShowAfterTheirTimesAreDropped(t *testing.T) {
	for _, forgotten := range []bool{false, true} {
		wfs, _, _ := newDirTimesWFS(t)
		wfs.option.NfsExport = true
		wfs.startDirTimes()
		shown := wfs.dirTimesFrom
		paths := make([]util.FullPath, dirMtimeMapMaxSize+1)
		for i := range paths {
			paths[i] = util.FullPath(fmt.Sprintf("/changed%d", i))
			if !forgotten {
				wfs.inodeToPath.Lookup(paths[i], 100, true, false, 0, true)
			}
			wfs.touchDirForPeer(paths[i], 0)
		}
		if kept := len(wfs.dirMtimeMap) + len(wfs.peerDirTimes); kept > dirMtimeMapMaxSize {
			t.Fatalf("forgotten %v: %d times kept, want at most %d", forgotten, kept, dirMtimeMapMaxSize)
		}
		for _, path := range paths {
			inode := wfs.inodeToPath.Lookup(path, 100, true, false, 0, true)
			if at, _ := wfs.shownDirTime(inode); !at.After(shown) {
				t.Fatalf("forgotten %v: %s shows %v after its change, the same as before", forgotten, path, at)
			}
		}
	}
}
