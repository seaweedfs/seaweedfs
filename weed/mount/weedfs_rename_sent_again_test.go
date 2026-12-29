package mount

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const otherRenameInode = 4242

// otherRenameEntry is what another client makes at the old name.
func otherRenameEntry(name string, isDirectory bool) *filer_pb.Entry {
	other := lostRenameFile(name, otherRenameInode)
	other.Attributes.Crtime, other.Attributes.Mtime = 200, 200
	if isDirectory {
		other.IsDirectory, other.Content = true, nil
		other.Attributes.FileMode, other.Attributes.FileSize = uint32(os.ModeDir|0o755), 0
	}
	return other
}

func putRenameEntry(store *renameRaceFiler, entry *filer_pb.Entry) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.entries[util.NewFullPath("/", entry.Name)] = proto.Clone(entry).(*filer_pb.Entry)
}

func wantStoredInode(t *testing.T, store *renameRaceFiler, path util.FullPath, want uint64) {
	t.Helper()
	if got := store.stored(path).GetAttributes().GetInode(); got != want {
		t.Errorf("the filer has the file %d at %s, want %d", got, path, want)
	}
}

// A filer renames a file and its answer is lost. Before the mount sends the
// rename again, another client makes a file at the old name, as with logs that
// are rotated or a file that is written under one temporary name over and over.
// That one stays: sent again, the rename would move it over the first.
func TestRenameWhoseAnswerWasLostLeavesTheFileMadeSince(t *testing.T) {
	for _, c := range []struct {
		name      string
		mux       bool // else a second filer is asked
		eventCame bool // of that file, before the rename has ended
	}{
		{"over the mux", true, false},
		{"over the mux, its event came", true, true},
		{"on the first of two filers", false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			store := newLostRenameStore()
			first := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
			filers := []*lostRenameFiler{first}
			if !c.mux {
				filers = append(filers, &lostRenameFiler{renameRaceFiler: store})
			}
			wfs := newLostRenameWFS(t, store, filers, lostRenameFile("tmp", lostRenameInode))
			if c.mux {
				wfs.streamMutate = newStreamMutateMux(wfs)
				t.Cleanup(wfs.streamMutate.Close)
			}
			other := otherRenameEntry("tmp", false)
			first.lose.Store(1)
			first.onLost = func() {
				putRenameEntry(store, other)
				if !c.eventCame {
					return
				}
				if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
					Directory:         "/",
					TsNs:              5000,
					EventNotification: &filer_pb.EventNotification{NewEntry: other, NewParentPath: "/"},
				}, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
					t.Errorf("apply the other client's create: %v", err)
				}
			}

			if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
				t.Fatalf("rename = %v, want OK: the first attempt moved the file", code)
			}
			wantStoredInode(t, store, "/final", lostRenameInode)
			wantStoredInode(t, store, "/tmp", otherRenameInode)
			for i, f := range filers {
				if got, want := f.renames.Load(), int32(1-i); got != want {
					t.Errorf("renames sent to filer %d = %d, want %d", i, got, want)
				}
			}
			if !c.eventCame {
				checkMovedLocally(t, wfs, "tmp", "final", lostRenameInode)
				return
			}
			for name, want := range map[util.FullPath]uint64{"/final": lostRenameInode, "/tmp": otherRenameInode} {
				if entry, _, err := wfs.metaCache.FindEntry(context.Background(), name); err != nil || entry.Inode != want {
					t.Errorf("the mount has %v (%v) at %s, want the file %d", entry, err, name, want)
				}
			}
		})
	}
}

// The first attempt did not reach the store. The rename is sent again while its
// source is still at the old name, written to since or not. Something else there
// can be the sign of an attempt that did: it stays, and the rename fails.
func TestRenameIsSentAgainWhileItsSourceIsThere(t *testing.T) {
	written := lostRenameFile("tmp", lostRenameInode)
	written.Content, written.Attributes.FileSize, written.Attributes.Mtime = []byte("candidate, longer"), 17, 300
	directory := func(name string, inode uint64) *filer_pb.Entry {
		dir := otherRenameEntry(name, true)
		dir.Attributes.Inode, dir.Attributes.Crtime = inode, 100
		return dir
	}
	unnumbered := otherRenameEntry("tmp", false)
	unnumbered.Attributes.Inode = 0
	for _, c := range []struct {
		name   string
		source *filer_pb.Entry
		since  *filer_pb.Entry // put at the old name after the first attempt
		sent   bool            // again
	}{
		{"as it was", lostRenameFile("tmp", lostRenameInode), nil, true},
		{"written to", lostRenameFile("tmp", lostRenameInode), written, true},
		{"stored without an inode", lostRenameFile("tmp", 0), nil, true},
		{"given an inode since", lostRenameFile("tmp", 0), lostRenameFile("tmp", lostRenameInode), true},
		{"a directory", directory("tmp", lostRenameInode), nil, true},
		{"another file", lostRenameFile("tmp", lostRenameInode), otherRenameEntry("tmp", false), false},
		{"another file, both stored without an inode", lostRenameFile("tmp", 0), unnumbered, false},
		{"a directory for the file", lostRenameFile("tmp", lostRenameInode), directory("tmp", lostRenameInode), false},
		{"another directory", directory("tmp", lostRenameInode), otherRenameEntry("tmp", true), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			store := newLostRenameStore()
			fake := &lostRenameFiler{renameRaceFiler: store}
			fake.lose.Store(1)
			fake.onLost = func() {
				if c.since != nil {
					putRenameEntry(store, c.since)
				}
			}
			wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, c.source)
			wfs.streamMutate = newStreamMutateMux(wfs)
			t.Cleanup(wfs.streamMutate.Close)

			code := renameFile(wfs, 1, 1, "tmp", "final")
			if c.sent {
				if code != fuse.OK || fake.renames.Load() != 2 {
					t.Fatalf("rename = %v, sent %d times, want OK after the second", code, fake.renames.Load())
				}
				if left := store.stored("/tmp"); left != nil {
					t.Errorf("the filer still has %v at the old name", left)
				}
				want := c.source
				if c.since != nil {
					want = c.since
				}
				wantStoredInode(t, store, "/final", want.Attributes.Inode)
				return
			}
			if code != fuse.EIO || fake.renames.Load() != 1 {
				t.Fatalf("rename = %v, sent %d times, want EIO after the first", code, fake.renames.Load())
			}
			wantStoredInode(t, store, "/tmp", c.since.Attributes.Inode)
			if moved := store.stored("/final"); moved != nil {
				t.Errorf("the filer has %v at the new name", moved)
			}
		})
	}
}

// The filer that is asked next does not have the source, but can pass the rename on
// to the one that does: that it finds nothing does not end the rename.
func TestRenameIsSentAgainToAFilerWithoutItsSource(t *testing.T) {
	store := newLostRenameStore()
	first, next := &lostRenameFiler{renameRaceFiler: store}, &lostRenameFiler{renameRaceFiler: store, missLookups: true}
	first.lose.Store(1)
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{first, next}, lostRenameFile("tmp", lostRenameInode))

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Errorf("rename = %v, want OK", code)
	}
	if first.renames.Load() != 1 || next.renames.Load() != 1 {
		t.Errorf("renames sent to the first = %d, to the next = %d, want 1 and 1", first.renames.Load(), next.renames.Load())
	}
	wantStoredInode(t, store, "/final", lostRenameInode)
}

// The answer of a directory's rename is lost after the move, and another client
// makes a directory at the old name. That one is not moved after the first.
func TestRenameOfADirectoryWhoseAnswerWasLostLeavesTheOneMadeSince(t *testing.T) {
	source := otherRenameEntry("tmp", true)
	source.Attributes.Inode, source.Attributes.Crtime = lostRenameInode, 100
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true}
	fake.lose.Store(1)
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, source)
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)
	fake.onLost = func() {
		other := otherRenameEntry("tmp", true)
		putRenameEntry(store, other)
		if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), &filer_pb.SubscribeMetadataResponse{
			Directory:         "/",
			TsNs:              5000,
			EventNotification: &filer_pb.EventNotification{NewEntry: other, NewParentPath: "/"},
		}, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
			t.Errorf("apply the other client's mkdir: %v", err)
		}
	}

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK || fake.renames.Load() != 1 {
		t.Errorf("rename = %v, sent %d times, want OK after the first, which moved it", code, fake.renames.Load())
	}
	wantStoredInode(t, store, "/final", lostRenameInode)
	wantStoredInode(t, store, "/tmp", otherRenameInode)
	for name, want := range map[string]uint64{"final": lostRenameInode, "tmp": otherRenameInode} {
		header, out := rootCaller(), &fuse.EntryOut{}
		if code := wfs.Lookup(make(chan struct{}), &header, name, out); code != fuse.OK || out.Attr.Ino != want {
			t.Errorf("a lookup of %s: %v, inode %d, want %d", name, code, out.Attr.Ino, want)
		}
	}
}

// An older filer refuses the second send for a concurrent write, which has the
// mount send the rename once more. That one looks for the source as well, and
// does not go over the mux, which cannot.
func TestRenameRefusedAfterALostAnswerLooksForItsSourceAgain(t *testing.T) {
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store}
	fake.lose.Store(1)
	store.refuseRename = errors.New("//tmp move commit error: " + filer.ErrTransactionConflict.Error())
	fake.beforeRename = func() {
		if fake.renames.Load() == 2 {
			putRenameEntry(store, otherRenameEntry("tmp", false))
		}
	}
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, lostRenameFile("tmp", lostRenameInode))
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.EIO {
		t.Errorf("rename = %v, want EIO", code)
	}
	if got := fake.renames.Load(); got != 2 {
		t.Errorf("renames sent = %d, want 2", got)
	}
	wantStoredInode(t, store, "/tmp", otherRenameInode)
}

// The first attempt did not reach the store, another client has put a file at
// the old name since, and the new name is a hard link of the source from before
// the rename. That link says nothing of the rename, which fails.
func TestRenameOfAHardLinkWhoseNameWasTakenFails(t *testing.T) {
	source := lostRenameFile("tmp", lostRenameInode)
	source.HardLinkId = filer.HardLinkId([]byte("link-of-tmp"))
	link := proto.Clone(source).(*filer_pb.Entry)
	link.Name = "final"
	store := newLostRenameStore()
	fake := &lostRenameFiler{renameRaceFiler: store}
	fake.lose.Store(1)
	fake.onLost = func() { putRenameEntry(store, otherRenameEntry("tmp", false)) }
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, source)
	putRenameEntry(store, link)
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.EIO {
		t.Errorf("rename = %v, want EIO: the link at the new name was there before", code)
	}
	wantStoredInode(t, store, "/tmp", otherRenameInode)
}

// A RENAME_NOREPLACE is answered without the check, and the rest of its answer is
// lost; another client takes the old name. A lookup finds the file at the new name,
// but not that the name was free before: EIO, as when the whole answer comes.
func TestNoReplaceRenameAnsweredWithoutTheCheckFailsAfterALostAnswer(t *testing.T) {
	store := newLostRenameStore()
	store.capabilities = []string{filer_pb.CapabilityRenameNoReplace}
	fake := &lostRenameFiler{renameRaceFiler: store, moveLost: true, firstEventOnly: true}
	fake.lose.Store(1)
	fake.onLost = func() { putRenameEntry(store, otherRenameEntry("tmp", false)) }
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{fake}, lostRenameFile("tmp", lostRenameInode))
	wfs.streamMutate = newStreamMutateMux(wfs)
	t.Cleanup(wfs.streamMutate.Close)

	if code := renameWithFlags(wfs, 1, "tmp", "final", RenameNoReplace); code != fuse.EIO {
		t.Errorf("rename = %v, want EIO: the filer did not say it checked the new name", code)
	}
	wantStoredInode(t, store, "/final", lostRenameInode)
	wantStoredInode(t, store, "/tmp", otherRenameInode)
}

// The first attempt did not reach the store, and the filer asked next is behind:
// it still has the file at the new name, where it was before it was renamed to the
// old one. That older version is no sign of the move, which is sent again.
func TestRenameIsSentAgainToAFilerThatStillHasTheFileAtTheNewName(t *testing.T) {
	source := lostRenameFile("tmp", lostRenameInode)
	source.CommitTsNs = 5000
	before := proto.Clone(source).(*filer_pb.Entry)
	before.Name, before.CommitTsNs = "final", 4000
	store := newLostRenameStore()
	first := &lostRenameFiler{renameRaceFiler: store}
	next := &lostRenameFiler{renameRaceFiler: store, behind: map[util.FullPath]*filer_pb.Entry{"/final": before}}
	first.lose.Store(1)
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{first, next}, source)

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.OK {
		t.Errorf("rename = %v, want OK", code)
	}
	if first.renames.Load() != 1 || next.renames.Load() != 1 {
		t.Errorf("renames sent to the first = %d, to the next = %d, want 1 and 1", first.renames.Load(), next.renames.Load())
	}
	wantStoredInode(t, store, "/final", lostRenameInode)
	if left := store.stored("/tmp"); left != nil {
		t.Errorf("the filer still has %v at the old name", left)
	}
}

// The rename sent again fails, and the filers asked for the outcome are behind as
// well: the file they show at the new name is the older version, which tells
// nothing of a move, and the rename fails.
func TestRenameOutcomeReadFromFilersThatAreBehindFails(t *testing.T) {
	source := lostRenameFile("tmp", lostRenameInode)
	source.CommitTsNs = 5000
	before := proto.Clone(source).(*filer_pb.Entry)
	before.Name, before.CommitTsNs = "final", 4000
	behind := map[util.FullPath]*filer_pb.Entry{"/final": before}
	store := newLostRenameStore()
	store.failRenames = true
	first := &lostRenameFiler{renameRaceFiler: store, behind: behind}
	next := &lostRenameFiler{renameRaceFiler: store, behind: behind}
	first.lose.Store(1)
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{first, next}, source)

	if code := renameFile(wfs, 1, 1, "tmp", "final"); code != fuse.EIO {
		t.Errorf("rename = %v, want EIO: the file was never moved", code)
	}
	wantStoredInode(t, store, "/tmp", lostRenameInode)
}
