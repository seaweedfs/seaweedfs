package mount

import (
	"context"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A writer that publishes a JSON status by writing NNNN.json.tmp-PID and
// renaming it over NNNN.json does so every few seconds, so the tmp name comes
// back again and again. The mount's own events about the previous round reach
// it through the subscription, later than its local apply, and can arrive
// while the next round's file sits at the tmp name. These tests feed such
// delayed events to a mount whose next tmp file is already there.

const (
	staleEarlierInode = uint64(8854146469129211641)
	staleLaterInode   = uint64(8854146469129211752)
	staleEarlierCrt   = int64(1796392775)
	staleLaterCrt     = int64(1796392778)
	// staleLaterTsNs is where the later file's create was logged, by a filer
	// (signature staleOtherFiler) other than the one whose events follow:
	// its clock does not fence them.
	staleLaterTsNs  = int64(1796392778500000000)
	staleOtherFiler = int32(7)
)

func staleEntry(name string, inode uint64, crtime int64, size uint64, fileId string) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name: name,
		Attributes: &filer_pb.FuseAttributes{
			Inode: inode, Crtime: crtime, Mtime: crtime, FileSize: size, FileMode: 0100644,
		},
		Chunks: []*filer_pb.FileChunk{{FileId: fileId, Size: size}},
	}
}

func applySubscribed(t *testing.T, wfs *WFS, resp *filer_pb.SubscribeMetadataResponse) {
	t.Helper()
	if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), resp, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatalf("apply event: %v", err)
	}
	wfs.metaCache.WaitForEntryInvalidations()
}

// staleRenameRound sets up the state after round k renamed its tmp file over
// the status file and round k+1 created the next tmp file: the earlier tmp
// inode now answers to the status name, the later one to the tmp name. With
// open, round k+1's file has a published, clean handle, as between its fsync
// and its rename, versioned by the filer that took its create.
func staleRenameRound(t *testing.T, open bool) (*WFS, *FileHandle) {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	tmp, final := util.FullPath("/dir/0100.json.tmp-7"), util.FullPath("/dir/0100.json")
	wfs.inodeToPath.Lookup(tmp, staleEarlierCrt, false, false, staleEarlierInode, true)
	if src, _ := wfs.inodeToPath.MovePath(tmp, final, 0); src != staleEarlierInode {
		t.Fatalf("local rename moved %d, want %d", src, staleEarlierInode)
	}
	if got := wfs.inodeToPath.Lookup(tmp, staleLaterCrt, false, false, staleLaterInode, true); got != staleLaterInode {
		t.Fatalf("later tmp inode = %d, want %d", got, staleLaterInode)
	}
	if !open {
		return wfs, nil
	}
	entry := staleEntry("0100.json.tmp-7", staleLaterInode, staleLaterCrt, 218846, "3,later")
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, staleLaterInode, entry, staleLaterTsNs, staleOtherFiler)
	fh.RememberPath(tmp)
	return wfs, fh
}

func staleRenameEvent(inode uint64, crtime int64) *filer_pb.SubscribeMetadataResponse {
	moved := staleEntry("0100.json", inode, crtime, 218686, "3,earlier")
	left := proto.Clone(moved).(*filer_pb.Entry)
	left.Name = "0100.json.tmp-7"
	return &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      1796392775195309000,
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      left,
			NewEntry:      moved,
			NewParentPath: "/dir",
			Signatures:    []int32{1, -1390797052},
		},
	}
}

// 12-04 mri-ss-dual-pvc-0100: the delayed rename of round k moved round k+1's
// tmp file to the status name. Its handle then published under that name and
// was refused, and the retry's data went straight into the status file while
// the rename of the tmp name failed with ENOENT.
func TestDelayedRenameOfEarlierFileDoesNotMoveTheNextOne(t *testing.T) {
	for _, open := range []bool{true, false} {
		name := "no handle"
		if open {
			name = "open handle"
		}
		t.Run(name, func(t *testing.T) {
			wfs, fh := staleRenameRound(t, open)
			applySubscribed(t, wfs, staleRenameEvent(staleEarlierInode, staleEarlierCrt))

			if got, _ := wfs.inodeToPath.GetPath(staleLaterInode); got != "/dir/0100.json.tmp-7" {
				t.Fatalf("round k+1's tmp file now answers to %q, want the tmp name it was created at", got)
			}
			if got, _ := wfs.inodeToPath.GetPath(staleEarlierInode); got != "/dir/0100.json" {
				t.Fatalf("round k's file answers to %q, want the status name", got)
			}
			if fh != nil {
				if got := fh.FullPath(); got != "/dir/0100.json.tmp-7" {
					t.Fatalf("handle path = %q, want the tmp name", got)
				}
				if fh.isDeleted {
					t.Fatal("handle marked deleted by an event about another file")
				}
			}
		})
	}
}

// The file an event renamed still follows it: a rename of the file the mount
// holds at the name, by another client, moves it as before.
func TestRenameOfTheFileHeldStillMovesIt(t *testing.T) {
	for _, open := range []bool{true, false} {
		name := "no handle"
		if open {
			name = "open handle"
		}
		t.Run(name, func(t *testing.T) {
			wfs, fh := staleRenameRound(t, open)
			event := staleRenameEvent(staleLaterInode, staleLaterCrt)
			event.EventNotification.NewEntry.Name = "elsewhere.json"
			applySubscribed(t, wfs, event)

			if got, _ := wfs.inodeToPath.GetPath(staleLaterInode); got != "/dir/elsewhere.json" {
				t.Fatalf("renamed file answers to %q, want /dir/elsewhere.json", got)
			}
			if fh != nil && fh.FullPath() != "/dir/elsewhere.json" {
				t.Fatalf("handle path = %q, want /dir/elsewhere.json", fh.FullPath())
			}
		})
	}
}

// An event that records no inode number says nothing about which file it
// moved, and is applied as before.
func TestRenameEventWithoutInodeStillMoves(t *testing.T) {
	wfs, _ := staleRenameRound(t, false)
	event := staleRenameEvent(0, 0)
	applySubscribed(t, wfs, event)
	if got, _ := wfs.inodeToPath.GetPath(staleLaterInode); got != "/dir/0100.json" {
		t.Fatalf("file at the old name answers to %q, want it moved to /dir/0100.json", got)
	}
}

// 12-04 mri-ss-dual-pvc-0115: the delayed create of round k's tmp file became
// the entry and base of round k+1's file at the same name. The flush then
// published against that base, the filer no longer had it, and every flush of
// the round failed with EIO.
func TestDelayedCreateOfEarlierFileDoesNotBecomeTheNextOnesBase(t *testing.T) {
	wfs, fh := staleRenameRound(t, true)
	want := proto.Clone(fh.GetEntry().GetEntry()).(*filer_pb.Entry)

	create := &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      1796392775117988000,
		EventNotification: &filer_pb.EventNotification{
			NewEntry:      staleEntry("0100.json.tmp-7", staleEarlierInode, staleEarlierCrt, 218686, "3,earlier"),
			NewParentPath: "/dir",
			Signatures:    []int32{1, -1390797052},
		},
	}
	applySubscribed(t, wfs, create)

	if got := fh.GetEntry().GetEntry(); got.GetAttributes().GetInode() != staleLaterInode || len(got.Chunks) != 1 || got.Chunks[0].FileId != "3,later" {
		t.Fatalf("handle entry = %v, want the later file's own %v", got, want)
	}
	if base := fh.baseEntry.Load(); base.GetAttributes().GetInode() != staleLaterInode {
		t.Fatalf("handle base = %v, want the later file's", base)
	}
	if fh.isDeleted {
		t.Fatal("handle marked deleted by the earlier file's create; its flushes would be dropped")
	}
	if got, _ := wfs.inodeToPath.GetPath(staleLaterInode); got != "/dir/0100.json.tmp-7" {
		t.Fatalf("later file answers to %q, want the tmp name", got)
	}

	// A delayed delete of the earlier file leaves the later one's handle be.
	del := &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      1796392775195277000,
		EventNotification: &filer_pb.EventNotification{
			OldEntry:   staleEntry("0100.json.tmp-7", staleEarlierInode, staleEarlierCrt, 218686, "3,earlier"),
			Signatures: []int32{1, -1390797052},
		},
	}
	applySubscribed(t, wfs, del)
	if fh.isDeleted {
		t.Fatal("handle marked deleted by a delayed delete of the earlier file; its flushes would be dropped")
	}
}

// Round k+1 can create its tmp file within the second of round k's: the
// delayed create of round k's file has the creation time of the one open.
func TestDelayedCreateOfEarlierFileInTheSameSecondLeavesTheNextOneBe(t *testing.T) {
	wfs, fh := staleRenameRound(t, true)
	fh.entry.Lock()
	fh.entry.Entry.Attributes.Crtime = staleEarlierCrt
	fh.entry.Unlock()
	fh.baseEntry.Load().Attributes.Crtime = staleEarlierCrt

	applySubscribed(t, wfs, &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      1796392775117988000,
		EventNotification: &filer_pb.EventNotification{
			NewEntry:      staleEntry("0100.json.tmp-7", staleEarlierInode, staleEarlierCrt, 218686, "3,earlier"),
			NewParentPath: "/dir",
			Signatures:    []int32{1, -1390797052},
		},
	})
	if fh.isDeleted {
		t.Fatal("handle marked deleted by the earlier file's create; its flushes would be dropped")
	}
	if got := fh.GetEntry().GetEntry(); got.GetAttributes().GetInode() != staleLaterInode || got.Chunks[0].FileId != "3,later" {
		t.Fatalf("handle entry = %v, want the later file's own", got)
	}
	if got, _ := wfs.inodeToPath.GetPath(staleLaterInode); got != "/dir/0100.json.tmp-7" {
		t.Fatalf("later file answers to %q, want the tmp name", got)
	}
}

// A later file another client put at the name is not filtered out as an
// earlier one: it reaches the handle, which gives the name up to it, as for a
// peer's rename over the file it has open (replacedByAnotherFile).
func TestLaterFileAtTheNameStillReachesTheHandle(t *testing.T) {
	wfs, fh := staleRenameRound(t, true)
	const laterStill = uint64(77)
	update := &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      1796392790000000000,
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "0100.json.tmp-7"},
			NewEntry:      staleEntry("0100.json.tmp-7", laterStill, staleLaterCrt+10, 99, "4,peer"),
			NewParentPath: "/dir",
		},
	}
	applySubscribed(t, wfs, update)
	if !fh.isDeleted {
		t.Fatal("a later file at the name did not reach the handle: it still publishes over the newcomer")
	}
	if got, found := wfs.inodeToPath.GetInode("/dir/0100.json.tmp-7"); found && got == staleLaterInode {
		t.Fatal("the handle's inode kept the name the later file has now")
	}
}

// A delete of the file the handle holds still marks it, as before.
func TestDeleteOfTheFileHeldStillMarksIt(t *testing.T) {
	wfs, fh := staleRenameRound(t, true)
	del := &filer_pb.SubscribeMetadataResponse{
		Directory: "/dir",
		TsNs:      1796392791000000000,
		EventNotification: &filer_pb.EventNotification{
			OldEntry: staleEntry("0100.json.tmp-7", staleLaterInode, staleLaterCrt, 218846, "3,later"),
		},
	}
	applySubscribed(t, wfs, del)
	if !fh.isDeleted {
		t.Fatal("a delete of the file the handle holds did not mark it")
	}
}

// After a takeover the new mount process replays the events its predecessor had
// not acknowledged, this mount's own renames of earlier rounds among them. By
// then the kernel has forgotten such a round's file, displaced from the status
// name by the next rename, and the table no longer knows its number. Its
// delayed rename still leaves the next tmp file at its name, held by no handle
// between its close and its own rename.
func TestDelayedRenameOfAForgottenEarlierFileLeavesTheNextOne(t *testing.T) {
	wfs, _ := staleRenameRound(t, false)
	wfs.inodeToPath.Forget(staleEarlierInode, 1, nil, nil)
	if wfs.inodeToPath.HasInode(staleEarlierInode) {
		t.Fatal("setup: the earlier file is still in the table")
	}
	applySubscribed(t, wfs, staleRenameEvent(staleEarlierInode, staleEarlierCrt))
	if got, _ := wfs.inodeToPath.GetPath(staleLaterInode); got != "/dir/0100.json.tmp-7" {
		t.Fatalf("round k+1's tmp file now answers to %q, want the tmp name it was created at", got)
	}
	if got, found := wfs.inodeToPath.GetInode("/dir/0100.json"); found && got == staleLaterInode {
		t.Fatal("the status name resolves to round k+1's tmp file")
	}
}

// With -nfsExport the table keeps the path of a file the kernel forgot, so the
// next tmp file can still be at its name, forgotten between its close and its
// own rename, when the delayed rename of the earlier file arrives.
func TestDelayedRenameOfAnEarlierFileLeavesTheNextForgottenOne(t *testing.T) {
	wfs, _ := staleRenameRound(t, false)
	wfs.inodeToPath.RetainForgotten(nfsExportForgottenInodes)
	wfs.inodeToPath.Forget(staleLaterInode, 1, nil, nil)
	applySubscribed(t, wfs, staleRenameEvent(staleEarlierInode, staleEarlierCrt))
	if got, _ := wfs.inodeToPath.GetForgottenPath(staleLaterInode); got != "/dir/0100.json.tmp-7" {
		t.Fatalf("round k+1's forgotten tmp file is retained at %q, want the tmp name", got)
	}
	if got, _ := wfs.inodeToPath.GetPath(staleEarlierInode); got != "/dir/0100.json" {
		t.Fatalf("round k's file answers to %q, want the status name", got)
	}
	own := staleRenameEvent(staleLaterInode, staleLaterCrt)
	own.TsNs++
	applySubscribed(t, wfs, own)
	if got, _ := wfs.inodeToPath.GetForgottenPath(staleLaterInode); got != "/dir/0100.json" {
		t.Fatalf("round k+1's own rename left its forgotten file retained at %q, want the status name", got)
	}
}

// A peer's rename names a file by the number its creator stored, which says
// nothing about the numbers here, so it moves whatever the table has at the
// source: here a file the table knows by another number.
func TestPeerRenameOfAFileTheTableKnowsByAnotherNumberMoves(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	const kept = uint64(4242)
	wfs.inodeToPath.Lookup("/dir/0100.json.tmp-7", staleLaterCrt, false, false, kept, true)
	event := staleRenameEvent(staleLaterInode, staleLaterCrt)
	event.EventNotification.Signatures = []int32{5}
	applySubscribed(t, wfs, event)
	if got, _ := wfs.inodeToPath.GetPath(kept); got != "/dir/0100.json" {
		t.Fatalf("renamed file answers to %q, want /dir/0100.json", got)
	}
}

// A peer's file can take the name with an older creation time than the open
// file's: renamed in from another name, or created on a host whose clock runs
// behind. The name must stop resolving to the replaced file's inode.
func TestPeerOlderFileTakesTheOpenName(t *testing.T) {
	const heldInode, peerInode = uint64(9000000000000000100), uint64(9000000000000000007)
	const heldCrt, peerCrt = int64(1796392778), int64(1796390000)
	peerSigs := []int32{5}
	moveIn := &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: 1796392790000000001, EventNotification: &filer_pb.EventNotification{
		OldEntry: staleEntry("backup", peerInode, peerCrt, 10, "3,old"), NewEntry: staleEntry("current", peerInode, peerCrt, 10, "3,old"), NewParentPath: "/dir", Signatures: peerSigs}}
	create := &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: 1796392790000000001, EventNotification: &filer_pb.EventNotification{
		NewEntry: staleEntry("current", peerInode, peerCrt, 10, "3,old"), Signatures: peerSigs}}
	targetDelete := &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: 1796392790000000000, EventNotification: &filer_pb.EventNotification{
		OldEntry: staleEntry("current", heldInode, heldCrt, 10, "3,new"), Signatures: peerSigs}}
	for _, tc := range []struct {
		name   string
		events []*filer_pb.SubscribeMetadataResponse
	}{
		{"rename over after a delete", []*filer_pb.SubscribeMetadataResponse{targetDelete, moveIn}},
		{"rename over in place", []*filer_pb.SubscribeMetadataResponse{moveIn}},
		{"create after a delete", []*filer_pb.SubscribeMetadataResponse{targetDelete, create}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			cur := util.FullPath("/dir/current")
			wfs.inodeToPath.Lookup(cur, heldCrt, false, false, heldInode, true)
			fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, heldInode, staleEntry("current", heldInode, heldCrt, 10, "3,new"), staleLaterTsNs, staleOtherFiler)
			fh.RememberPath(cur)
			for _, event := range tc.events {
				applySubscribed(t, wfs, event)
			}
			if got, found := wfs.inodeToPath.GetInode(cur); found && got == heldInode {
				t.Fatalf("%s still resolves to the replaced file's inode (handle deleted=%v)", cur, fh.isDeleted)
			}
		})
	}
}

// Two mounts that create one path within the same second store the same inode
// number, and the later file gets the next number here. A peer's rename of it
// still moves it.
func TestPeerRenameOfFileWithCollidingInodeMoves(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	wfs.inodeToPath.Lookup("/dir/a", staleEarlierCrt, false, false, staleEarlierInode, true)
	local := wfs.inodeToPath.Lookup("/dir/tmp", staleEarlierCrt, false, false, staleEarlierInode, true)
	if local == staleEarlierInode {
		t.Fatalf("colliding file got the stored number %d", local)
	}
	moved := staleEntry("b", staleEarlierInode, staleEarlierCrt, 10, "3,peer")
	left := proto.Clone(moved).(*filer_pb.Entry)
	left.Name = "tmp"
	applySubscribed(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: 1796392790000000001, EventNotification: &filer_pb.EventNotification{
		OldEntry: left, NewEntry: moved, NewParentPath: "/dir", Signatures: []int32{5}}})
	if got, _ := wfs.inodeToPath.GetPath(local); got != "/dir/b" {
		t.Fatalf("renamed file answers to %q, want /dir/b", got)
	}
}

// A peer's delete of an earlier file at the name, logged by another filer
// than the one behind the handle's version, is not about the held file.
func TestPeerDeleteOfEarlierFileKeepsTheHandle(t *testing.T) {
	wfs, fh := staleRenameRound(t, true)
	applySubscribed(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: 1796392775195309000, EventNotification: &filer_pb.EventNotification{
		OldEntry: staleEntry("0100.json.tmp-7", staleEarlierInode, staleEarlierCrt, 218686, "3,earlier"), Signatures: []int32{5}}})
	if fh.isDeleted {
		t.Fatal("handle marked deleted by a peer's delete of another file")
	}
	if got, _ := wfs.inodeToPath.GetPath(staleLaterInode); got != "/dir/0100.json.tmp-7" {
		t.Fatalf("held file answers to %q, want the tmp name", got)
	}
}

// A peer renamed a name of an open hard-linked file to /dir/u, and a lookup
// here gave /dir/u to the open file before the events arrived. The first of
// them takes the file that was there off the name.
func TestEventAboutAnotherFileLeavesOpenHardLinkAlone(t *testing.T) {
	const held, other = uint64(42), uint64(7)
	entry := func(name string, inode uint64, link string, names int32) *filer_pb.Entry {
		e := staleEntry(name, inode, staleLaterCrt, 100, "3,"+name)
		if link != "" {
			e.HardLinkId, e.HardLinkCounter = []byte(link), names
		}
		return e
	}
	for _, tc := range []struct {
		name    string
		was     *filer_pb.Entry
		movedTo string
	}{
		{"a file with one name removed", entry("u", other, "", 0), ""},
		{"the last name of a linked file removed", entry("u", other, "other", 1), ""},
		{"one of two names of a linked file removed", entry("u", other, "other", 2), ""},
		{"a linked file of the same number removed", entry("u", held, "other", 1), ""},
		{"a file with one name renamed", entry("u", other, "", 0), "v"},
		{"a name of a linked file renamed", entry("u", other, "other", 2), "v"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			for _, name := range []util.FullPath{"/dir/x", "/dir/u"} {
				wfs.inodeToPath.Lookup(name, staleLaterCrt, false, true, held, true)
			}
			fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, held, entry("x", held, "held", 2), staleLaterTsNs, staleOtherFiler)
			fh.RememberPath("/dir/x")

			event := &filer_pb.EventNotification{OldEntry: tc.was, Signatures: []int32{5}}
			if tc.movedTo != "" {
				event.NewEntry, event.NewParentPath = proto.Clone(tc.was).(*filer_pb.Entry), "/dir"
				event.NewEntry.Name = tc.movedTo
			}
			applySubscribed(t, wfs, &filer_pb.SubscribeMetadataResponse{Directory: "/dir", TsNs: staleLaterTsNs + 1, EventNotification: event})

			if fh.isDeleted || fh.linkRefresh != nil {
				t.Fatalf("the event reached the open file: deleted=%v, link to read again %q", fh.isDeleted, fh.linkRefresh)
			}
			if got, _ := wfs.inodeToPath.GetInode("/dir/u"); got != held {
				t.Fatalf("/dir/u answers to %d, want the open file %d", got, held)
			}
			if got, found := wfs.inodeToPath.GetInode("/dir/v"); found && got == held {
				t.Fatal("the open file got the name the other file was renamed to")
			}
		})
	}
}

func TestAnotherFileByLinkIdOrNumber(t *testing.T) {
	for _, tc := range []struct {
		name                string
		eventInode          uint64
		eventLink, heldLink string
		heldInode           uint64
		want                bool
	}{
		{"one file", 42, "", "", 42, false},
		{"two files", 7, "", "", 42, true},
		{"event without a number", 0, "", "", 42, false},
		{"held file without a number", 7, "", "", 0, false},
		{"linked since the event", 42, "", "a", 42, false},
		{"linked, not known here yet", 42, "a", "", 42, false},
		{"a file with one name, a linked one held", 7, "", "a", 42, true},
		{"a linked file, one with one name held", 7, "a", "", 42, true},
		{"two names of one file", 7, "a", "a", 42, false},
		{"two linked files of one number", 42, "a", "b", 42, true},
	} {
		inv := meta_cache.EntryInvalidation{Inode: tc.eventInode, HardLinkId: []byte(tc.eventLink)}
		if got := anotherFile(inv, tc.heldInode, []byte(tc.heldLink)); got != tc.want {
			t.Errorf("%s: another file = %v, want %v", tc.name, got, tc.want)
		}
	}
}
