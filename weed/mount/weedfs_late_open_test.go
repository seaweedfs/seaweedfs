//go:build linux

package mount

import (
	"context"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// goesOnFiler has another client take the file from the name tmp now, which the events
// that it returns tell.
var goesOnFiler = map[string]func(r *lostNameRun) []*filer_pb.SubscribeMetadataResponse{
	"removed": func(r *lostNameRun) []*filer_pb.SubscribeMetadataResponse {
		return []*filer_pb.SubscribeMetadataResponse{peerDelete(r.T, r.fake, "tmp")}
	},
	"replaced": func(r *lostNameRun) []*filer_pb.SubscribeMetadataResponse {
		return []*filer_pb.SubscribeMetadataResponse{peerDelete(r.T, r.fake, "tmp"), r.replaceOnFiler()}
	},
	// One event, as an earlier filer tells it. The file that comes is known here.
	"displaced": func(r *lostNameRun) []*filer_pb.SubscribeMetadataResponse {
		r.putNew()
		return []*filer_pb.SubscribeMetadataResponse{r.renameOnFiler("new", "tmp", 77)}
	},
}

func (r *lostNameRun) apply(events ...*filer_pb.SubscribeMetadataResponse) error {
	for _, event := range events {
		if err := r.wfs.metaCache.ApplyMetadataResponse(context.Background(), event, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
			return err
		}
	}
	r.wfs.metaCache.WaitForEntryInvalidations()
	return nil
}

// sent counts the requests to store a file.
func (r *lostNameRun) sent() int {
	r.fake.mu.Lock()
	defer r.fake.mu.Unlock()
	return r.fake.creates + r.fake.updates
}

func (r *lostNameRun) close(id FileHandleId) fuse.Status {
	return r.wfs.Flush(nil, &fuse.FlushIn{InHeader: r.header(1), Fh: uint64(id)})
}

// Another client takes the file from the name, and before the event of that is here a
// program opens the name for writing: it means the file that is there now, or a new one.
// What it writes is not dropped with the file that has gone. What is written to a file
// that was open before, or that the filer had since the open, is.
func TestWritesAfterAnOpenOfAFileThatHasGone(t *testing.T) {
	for how, change := range goesOnFiler {
		for opened, c := range map[string]struct {
			at   time.Duration // before the change
			want fuse.Status
		}{"after": {0, fuse.EIO}, "before": {2 * lostNameWait, fuse.OK}, "stored since": {-1, fuse.OK}} {
			for when, early := range map[string]bool{"written at once": true, "written later": false, "the next file is known": true} {
				t.Run(how+"/opened "+opened+"/"+when, func(t *testing.T) {
					r := newLostNameRun(t)
					events := change(r)
					id := r.open(1, os.O_WRONLY, fuse.OK)
					fh := r.wfs.GetHandle(id)
					switch {
					case c.at < 0:
						fh.openedToWrite.Store(0)
					case c.at > 0:
						fh.openedToWrite.Add(-int64(c.at))
					}
					if early {
						writeUnstored(fh)
					}
					if when == "the next file is known" {
						r.applyBehind(fh, events...)
					} else if err := r.apply(events...); err != nil {
						t.Fatal(err)
					}
					if !early {
						writeUnstored(fh)
					}
					fh.openedToWrite.Add(-min(fh.openedToWrite.Load(), int64(2*lostNameWait))) // much later
					sent := r.sent()
					began := time.Now()
					if code := r.close(id); code != c.want {
						t.Errorf("close: %v, want %v", code, c.want)
					}
					if n := r.sent() - sent; n > 1 {
						t.Errorf("the close sent the file %d times", n)
					}
					if took := time.Since(began); took > lostNameWait/2 {
						t.Errorf("the close waited %v for an event that is here", took)
					}
					if inode, found := r.wfs.inodeToPath.GetInode("/tmp"); found && inode == r.inode {
						t.Error("the name still leads to the file that has gone")
					}
					if how == "removed" {
						if r.fake.stored("tmp") != nil {
							t.Error("the file was made again")
						}
						return
					}
					want := len(events[len(events)-1].EventNotification.NewEntry.Chunks)
					wantStored(t, r.fake, "tmp", want, 0)
				})
			}
		}
	}
}

// putOther has another client store a file with that number at the name other.
func (r *lostNameRun) putOther(number uint64) *filer_pb.Entry {
	r.fake.mu.Lock()
	defer r.fake.mu.Unlock()
	return r.fake.store(&filer_pb.Entry{Name: "other", Attributes: &filer_pb.FuseAttributes{Inode: number, Crtime: 2}})
}

// takenHere has another client remove another file in the directory, which the mount
// hears of.
func (r *lostNameRun) takenHere() {
	r.Helper()
	r.putOther(44)
	r.cache("other")
	if err := r.apply(peerDelete(r.T, r.fake, "other")); err != nil {
		r.Fatal(err)
	}
}

// Each way in which another client takes the name of a file has the opens for writing in
// that directory ask the filer.
func TestWaysToTakeAName(t *testing.T) {
	for how, change := range map[string]func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse{
		"removed": func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse {
			return peerDelete(r.T, r.fake, "other")
		},
		"renamed away": func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse {
			return r.renameOnFiler("other", "moved", 77)
		},
		// As a filer tells it that does not report the delete of the file by itself.
		"displaced from another directory": func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse {
			r.wfs.inodeToPath.Lookup("/other", 2, false, false, 44, true)
			old, entry := &filer_pb.Entry{Name: "other", Attributes: &filer_pb.FuseAttributes{Inode: 45, Crtime: 2}}, r.putOther(45)
			return &filer_pb.SubscribeMetadataResponse{Directory: "/elsewhere", TsNs: entry.CommitTsNs, EventNotification: &filer_pb.EventNotification{OldEntry: old, NewEntry: entry, NewParentPath: "/"}}
		},
		// One event, as for an upload.
		"replaced": func(r *lostNameRun) *filer_pb.SubscribeMetadataResponse {
			old, entry := r.fake.stored("other"), r.putOther(45)
			return &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: entry.CommitTsNs, EventNotification: &filer_pb.EventNotification{OldEntry: old, NewEntry: entry, NewParentPath: "/"}}
		},
	} {
		t.Run(how, func(t *testing.T) {
			r := newLostNameRun(t)
			r.putOther(44)
			r.cache("other")
			if err := r.apply(change(r)); err != nil {
				t.Fatal(err)
			}
			asked := r.lookups()
			r.open(1, os.O_WRONLY, fuse.OK)
			if n := r.lookups() - asked; n != 1 {
				t.Errorf("the open asked the filer %d times, want once", n)
			}
		})
	}
}

// Where other clients take names from files, an open for writing asks the filer whether
// the file it found is still the one at the name. If not, the kernel looks the name up
// again, once the event is here.
func TestOpenForWritingWhereNamesAreTaken(t *testing.T) {
	changes := map[string]func(r *lostNameRun) []*filer_pb.SubscribeMetadataResponse{
		"renamed": func(r *lostNameRun) []*filer_pb.SubscribeMetadataResponse {
			return []*filer_pb.SubscribeMetadataResponse{r.renameOnFiler("tmp", "final", 77)}
		},
	}
	for how, change := range goesOnFiler {
		changes[how] = change
	}
	for how, change := range changes {
		t.Run(how, func(t *testing.T) {
			r := newLostNameRun(t)
			r.takenHere()
			events := change(r)
			applied := make(chan error, 1)
			time.AfterFunc(50*time.Millisecond, func() { applied <- r.apply(events...) })
			r.open(1, os.O_WRONLY, fuse.Status(syscall.ESTALE))
			if err := <-applied; err != nil {
				t.Fatal(err)
			}
		})
	}
	t.Run("still there", func(t *testing.T) {
		r := newLostNameRun(t)
		r.takenHere()
		asked := r.lookups()
		id := r.open(1, os.O_WRONLY, fuse.OK)
		if n := r.lookups() - asked; n != 1 {
			t.Errorf("the open asked the filer %d times, want once", n)
		}
		// The file goes only now: the program writes to a file without a name.
		if err := r.apply(peerDelete(t, r.fake, "tmp")); err != nil {
			t.Fatal(err)
		}
		writeUnstored(r.wfs.GetHandle(id))
		if code := r.close(id); code != fuse.OK {
			t.Errorf("close: %v", code)
		}
	})
}

// An open for writing costs no request where no other client takes names from files, and
// neither does one for reading. Elsewhere it costs one.
func TestOpenForWritingWhereNobodyTakesNames(t *testing.T) {
	r := newLostNameRun(t)
	opens := func(flags, want int) {
		t.Helper()
		asked := r.lookups()
		r.wfs.ReleaseHandle(r.openOnce(flags))
		if n := r.lookups() - asked; n != want {
			t.Errorf("an open with flags %x asked the filer %d times, want %d", flags, n, want)
		}
	}
	opens(os.O_WRONLY, 0)
	// Another client removes a directory, makes a file and changes one, this mount removes
	// it.
	r.fake.mu.Lock()
	r.fake.store(&filer_pb.Entry{Name: "sub", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Inode: 50, Crtime: 2, FileMode: uint32(os.ModeDir | 0755)}})
	r.fake.mu.Unlock()
	r.cache("sub")
	removed := peerDelete(t, r.fake, "sub")
	made := r.putOther(44)
	create := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: made.CommitTsNs, EventNotification: &filer_pb.EventNotification{NewEntry: made}}
	update := &filer_pb.SubscribeMetadataResponse{Directory: "/", TsNs: made.CommitTsNs + 1, EventNotification: &filer_pb.EventNotification{OldEntry: made, NewEntry: made, NewParentPath: "/"}}
	own := peerDelete(t, r.fake, "other")
	own.EventNotification.Signatures = []int32{r.wfs.signature}
	// It moves a file that is known here to a free name.
	r.wfs.inodeToPath.Lookup("/elsewhere/new", 2, false, false, 45, true)
	free := r.putOther(45)
	moved := &filer_pb.SubscribeMetadataResponse{Directory: "/elsewhere", TsNs: free.CommitTsNs, EventNotification: &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: "new", Attributes: free.Attributes}, NewEntry: free, NewParentPath: "/"}}
	if err := r.apply(removed, create, update, own, moved); err != nil {
		t.Fatal(err)
	}
	opens(os.O_WRONLY, 0)
	r.takenHere()
	opens(os.O_RDONLY, 0)
	opens(os.O_RDWR, 1)
	noted := &r.wfs.inodeToPath.dirStateOf("/").namesTaken
	*noted = time.Now().Add(-30 * time.Minute) // as for a log that is rotated twice an hour
	opens(os.O_WRONLY, 1)
	*noted = time.Now().Add(-namesTakenWait - time.Second)
	opens(os.O_WRONLY, 0)
	// An open that looks the file up on the filer anyway does not ask a second time.
	*noted = time.Now()
	r.wfs.inodeToPath.NoteChanged("/tmp")
	opens(os.O_WRONLY, 1)
}

func (r *lostNameRun) openOnce(flags int) FileHandleId {
	r.Helper()
	out := &fuse.OpenOut{}
	if code := r.wfs.Open(make(chan struct{}), &fuse.OpenIn{InHeader: r.header(1), Flags: uint32(flags)}, out); code != fuse.OK {
		r.Fatalf("open: %v", code)
	}
	return FileHandleId(out.Fh)
}

// The time that counts is that of the change, or of its event where that has none. A
// filer whose clock is ahead has not made it later than now.
func TestOpenedAround(t *testing.T) {
	now := time.Now().UnixNano()
	fh := &FileHandle{}
	if fh.openedAround(meta_cache.EntryInvalidation{MutationTsNs: now}) {
		t.Error("a file that was not opened for writing")
	}
	for change, want := range map[*meta_cache.EntryInvalidation]map[time.Duration]bool{
		{MutationTsNs: now - int64(time.Minute), TsNs: now}: {30 * time.Second: true, time.Minute + lostNameWait/2: true, time.Minute + 2*lostNameWait: false},
		{TsNs: now}:                            {lostNameWait / 2: true, 2 * lostNameWait: false},
		{MutationTsNs: now + int64(time.Hour)}: {0: true, lostNameWait / 2: true, 2 * lostNameWait: false},
	} {
		for ago, want := range want {
			fh.openedToWrite.Store(now - int64(ago))
			if got := fh.openedAround(*change); got != want {
				t.Errorf("opened %v ago, change %d, event %d: %v", ago, change.MutationTsNs-now, change.TsNs-now, got)
			}
		}
	}
}

// The event comes after the open has found the file, and before the open is noted: the
// handle has been ended by then, or left to an open before it, so the open starts over.
func TestEventBeforeAnOpenIsNoted(t *testing.T) {
	for how, change := range goesOnFiler {
		for before, flags := range map[string]int{"open for reading": os.O_RDONLY, "open for writing": os.O_WRONLY} {
			t.Run(how+"/"+before, func(t *testing.T) {
				r := newLostNameRun(t)
				fh := r.wfs.GetHandle(r.open(1, flags, fuse.OK))
				noted := fh.openedToWrite.Load()
				if err := r.apply(change(r)...); err != nil {
					t.Fatal(err)
				}
				asked := r.lookups()
				if !r.wfs.noteOpenToWrite(context.Background(), fh, "/tmp") {
					t.Error("the open goes on with the file that has gone")
				}
				if n := r.lookups() - asked; n != 0 {
					t.Errorf("%d requests about a file that is known to have gone", n)
				}
				if fh.openedToWrite.Load() != noted {
					t.Error("an open that starts over is noted")
				}
			})
		}
	}
}

// An open that starts over leaves the note of one before it, and what that one writes
// is not dropped.
func TestOpenThatStartsOverLeavesAnEarlierNote(t *testing.T) {
	r := newLostNameRun(t)
	id := r.open(1, os.O_WRONLY, fuse.OK)
	r.takenHere()
	event, applied := peerDelete(t, r.fake, "tmp"), make(chan error, 1)
	time.AfterFunc(50*time.Millisecond, func() { applied <- r.apply(event) })
	r.open(2, os.O_WRONLY, fuse.Status(syscall.ESTALE))
	if err := <-applied; err != nil {
		t.Fatal(err)
	}
	writeUnstored(r.wfs.GetHandle(id))
	if code := r.close(id); code != fuse.EIO {
		t.Errorf("close: %v, want EIO", code)
	}
}

// What is written to a file that this mount removed goes with it, however short before
// the file was opened.
func TestWritesToAFileThatThisMountRemoved(t *testing.T) {
	r := newLostNameRun(t)
	id := r.open(1, os.O_WRONLY, fuse.OK)
	event := peerDelete(t, r.fake, "tmp")
	event.EventNotification.Signatures = []int32{r.wfs.signature}
	if err := r.apply(event); err != nil {
		t.Fatal(err)
	}
	writeUnstored(r.wfs.GetHandle(id))
	if code := r.close(id); code != fuse.OK {
		t.Errorf("close: %v", code)
	}
}

// A file that has followed a rename without being given the name here ends the same way:
// by the event of its removal, or by a later rename over the name.
func TestWritesToARenamedFileThatGoes(t *testing.T) {
	for opened, want := range map[string]fuse.Status{"after": fuse.EIO, "before": fuse.OK} {
		for _, how := range []string{"removed", "displaced"} {
			t.Run(how+"/opened "+opened, func(t *testing.T) {
				r := newLostNameRun(t)
				id := r.open(1, os.O_WRONLY, fuse.OK)
				fh := r.wfs.GetHandle(id)
				now := time.Now().UnixNano()
				if opened == "before" {
					fh.openedToWrite.Add(-int64(2 * lostNameWait))
				}
				r.wfs.inodeToPath.RemovePathOf(r.inode, "/tmp")
				number, crtime, _ := fh.fileIdentity()
				event := meta_cache.EntryInvalidation{Path: "/final", TsNs: now, MutationTsNs: now, Inode: number, Crtime: crtime, Signatures: []int32{77}}
				lock := r.wfs.fhLockTable.AcquireLock("test", fh.fh, util.ExclusiveLock)
				fh.followedRename = followedRename{to: "/final", tsNs: now - 1}
				r.wfs.fhLockTable.ReleaseLock(fh.fh, lock)
				if how == "removed" {
					event.Deleted = true
					if !r.wfs.followFromNote(fh, event) {
						t.Fatal("the event is not taken for one about the file")
					}
				} else {
					later := r.wfs.GetHandle(r.openOther())
					r.wfs.fhMap.SetRenamedTo("/final", later, now+1, nil)
					event.Path, event.RenamedTo = "/tmp", "/final"
					if r.wfs.noteRenamedTo(fh, event) {
						t.Fatal("the later rename did not destroy the file")
					}
				}
				writeUnstored(fh)
				if code := r.close(id); code != want {
					t.Errorf("close: %v, want %v", code, want)
				}
			})
		}
	}
}

// With -writebackCache the file is stored after the close has returned: what the filer
// refuses then is kept for recovery, whether the event comes before the close or after.
func TestDeferredFlushAfterAnOpenOfAFileThatHasGone(t *testing.T) {
	sleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	t.Cleanup(func() { metadataFlushSleep = sleep })
	for how, change := range goesOnFiler {
		for opened, c := range map[string]struct {
			before time.Duration // the change
			kept   int
		}{"after": {0, 1}, "before": {2 * lostNameWait, 0}} {
			for _, early := range []bool{true, false} {
				t.Run(how+"/opened "+opened+map[bool]string{true: "/event before the close", false: "/event after the close"}[early], func(t *testing.T) {
					r := newLostNameRun(t)
					r.wfs.option.WritebackCache = true
					r.wfs.option.CacheDirForWrite = t.TempDir()
					events := change(r)
					id := r.open(1, os.O_WRONLY, fuse.OK)
					fh := r.wfs.GetHandle(id)
					fh.openedToWrite.Add(-int64(c.before))
					writeUnstored(fh)
					if early {
						if err := r.apply(events...); err != nil {
							t.Fatal(err)
						}
					}
					if code := r.close(id); code != fuse.OK {
						t.Fatalf("close: %v", code)
					}
					if !early {
						if err := r.apply(events...); err != nil {
							t.Fatal(err)
						}
					}
					fh.asyncFlushPending.Store(false)
					r.wfs.completeAsyncFlush(fh)
					if records, err := globFailedContent(t, r.wfs); err != nil || len(records) != c.kept {
						t.Errorf("recovery records %v, want %d: %v", records, c.kept, err)
					}
					if how == "removed" {
						if r.fake.stored("tmp") != nil {
							t.Error("the file was made again")
						}
						return
					}
					wantStored(t, r.fake, "tmp", len(events[len(events)-1].EventNotification.NewEntry.Chunks), 0)
				})
			}
		}
	}
}

// What is kept of a renamed file that has gone stays so when another file is renamed to
// the name much later.
func TestLaterRenameOverTheNameOfAFileThatHasGone(t *testing.T) {
	r := newLostNameRun(t)
	id := r.open(1, os.O_WRONLY, fuse.OK)
	fh := r.wfs.GetHandle(id)
	now := time.Now().UnixNano()
	r.wfs.inodeToPath.RemovePathOf(r.inode, "/tmp")
	number, crtime, _ := fh.fileIdentity()
	lock := r.wfs.fhLockTable.AcquireLock("test", fh.fh, util.ExclusiveLock)
	fh.followedRename = followedRename{to: "/final", tsNs: now - 1}
	r.wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	r.wfs.fhMap.SetRenamedTo("/final", fh, now-1, nil)
	r.wfs.followFromTakenName(meta_cache.EntryInvalidation{Path: "/final", Deleted: true, TsNs: now, MutationTsNs: now, Inode: number, Crtime: crtime, Signatures: []int32{77}})
	writeUnstored(fh)
	much := now + int64(time.Minute)
	fh.openedToWrite.Add(-int64(time.Minute))
	r.wfs.followFromTakenName(meta_cache.EntryInvalidation{Path: "/next", RenamedTo: "/final", TsNs: much, MutationTsNs: much, Inode: 99, Crtime: crtime + 1, Signatures: []int32{77}})
	if code := r.close(id); code != fuse.EIO {
		t.Errorf("close: %v, want EIO", code)
	}
}

// The note is kept with the directory: when another client's rename of it is heard of
// after the new name was looked up, when the kernel forgets the inode that has the name
// then, and for a mount root that ends in a slash.
func TestNamesTakenGoWithTheDirectory(t *testing.T) {
	i := NewInodeToPath("/", 0)
	i.Lookup("/a", 1, true, false, 10, true)
	i.NoteNameTaken("/a/file")
	later := i.Lookup("/b", 1, true, false, 10, true)
	if later == 10 {
		t.Fatal("the new name has the inode of the old one")
	}
	now := time.Now().UnixNano()
	i.MoveDirectory(10, "/a", "/b", 10, now, now)
	if inode, _ := i.GetInode("/b"); inode != later {
		t.Fatalf("/b leads to inode %d, want %d", inode, later)
	}
	if !i.NamesTakenLately("/b/file") {
		t.Error("the note is gone with the rename")
	}
	i.dirStates[10].namesTaken = time.Time{} // as if noted after the rename
	i.Forget(later, 1, nil, nil)
	if inode, _ := i.GetInode("/b"); inode != 10 {
		t.Fatalf("/b leads to inode %d, want 10", inode)
	}
	if !i.NamesTakenLately("/b/file") {
		t.Error("the note is gone with the inode")
	}
	for _, root := range []util.FullPath{"/", "/run", "/run/"} {
		i, path := NewInodeToPath(root, 0), root.Child("file")
		if i.NamesTakenLately(path) {
			t.Errorf("root %s: noted before", root)
		}
		i.NoteNameTaken(path)
		if !i.NamesTakenLately(path) {
			t.Errorf("root %s: not noted", root)
		}
	}
}

// openOther opens another file than tmp.
func (r *lostNameRun) openOther() FileHandleId {
	r.Helper()
	r.putNew()
	inode, _ := r.wfs.inodeToPath.GetInode("/new")
	header, out := r.header(3), &fuse.OpenOut{}
	header.NodeId = inode
	r.wfs.option.DefaultPermissions = true
	if code := r.wfs.Open(make(chan struct{}), &fuse.OpenIn{InHeader: header, Flags: uint32(os.O_RDONLY)}, out); code != fuse.OK {
		r.Fatalf("open of the other file: %v", code)
	}
	r.Cleanup(func() { r.wfs.ReleaseHandle(FileHandleId(out.Fh)) })
	return FileHandleId(out.Fh)
}
