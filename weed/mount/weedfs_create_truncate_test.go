package mount

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	ifNotExists  = filer_pb.WriteCondition_IF_NOT_EXISTS
	ifEntryEqual = filer_pb.WriteCondition_IF_ENTRY_EQUAL
)

// conditionLogFiler notes the condition each create came with. As the filer
// does, it lets a file keep its number and creation time when it is stored over.
type conditionLogFiler struct {
	*lostCreateFiler
	// looked and refused are what other clients put at the name after each
	// lookup and each refused create, one after the other: nil for nothing.
	looked, refused []*filer_pb.Entry

	logMu sync.Mutex
	kinds []filer_pb.WriteCondition_Kind
}

func (s *conditionLogFiler) next(states *[]*filer_pb.Entry) {
	if len(*states) > 0 {
		s.put((*states)[0])
		*states = (*states)[1:]
	}
}

func (s *conditionLogFiler) CreateEntry(ctx context.Context, r *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.logMu.Lock()
	for _, c := range r.GetCondition().GetClauses() {
		s.kinds = append(s.kinds, c.Kind)
	}
	s.logMu.Unlock()
	if old := s.stored(); old != nil {
		r = proto.Clone(r).(*filer_pb.CreateEntryRequest)
		r.Entry.Attributes.Inode, r.Entry.Attributes.Crtime = filer.FromPbEntry(r.Directory, old).ShownInode(), old.Attributes.Crtime
	}
	resp, err := s.lostCreateFiler.CreateEntry(ctx, r)
	if resp.GetError() != "" {
		s.next(&s.refused)
	}
	return resp, err
}

func (s *conditionLogFiler) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	defer s.next(&s.looked)
	return s.lostCreateFiler.LookupDirectoryEntry(ctx, r)
}

func (s *conditionLogFiler) conditions() []filer_pb.WriteCondition_Kind {
	s.logMu.Lock()
	defer s.logMu.Unlock()
	return slices.Clone(s.kinds)
}

// newTruncatingCreate opens /file, which the filer does not have, by a create
// with flags for user 1000 of group 20, and gives it the one chunk mine.
func newTruncatingCreate(t *testing.T, flags uint32) (wfs *WFS, fh *FileHandle, fake *conditionLogFiler, mine []*filer_pb.FileChunk) {
	t.Helper()
	fake = &conditionLogFiler{lostCreateFiler: newLostCreateFiler(nil)}
	mine = []*filer_pb.FileChunk{lostCreateChunk(1)}
	wfs, fh = newLostCreate(t, fake, mine, nil)
	fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.Uid, e.Attributes.Gid = 1000, 20 })
	fh.installCreated(fh.GetEntry().GetEntry(), true, &fuse.CreateIn{
		InHeader: fuse.InHeader{Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}},
		Flags:    flags,
	})
	fh.fhs[fh.fh] = flags&syscall.O_APPEND != 0
	return wfs, fh, fake, mine
}

// peerFile is what another client has made at /file since: a file of 900
// bytes, of the user that opens /file here, who has the uid 2000 at the filer.
func peerFile(edit func(*filer_pb.Entry)) *filer_pb.Entry {
	e := &filer_pb.Entry{Name: "file", Chunks: []*filer_pb.FileChunk{lostCreateChunk(8), lostCreateChunk(9)},
		Attributes: &filer_pb.FuseAttributes{Inode: 99, Crtime: 5, Mtime: 6, FileMode: 0o644, Uid: 2000, Gid: 20, FileSize: 900}}
	if edit != nil {
		edit(e)
	}
	return e
}

// Two clients open a new file with O_CREAT|O_TRUNC, as two runs of a program
// that writes its output do. Neither finds one, and both creates wait for the
// close. The one that closes last stores its content, as it does where both
// opened one file: the later open emptied it.
func TestTruncatingCreateGoesOverAFileMadeSince(t *testing.T) {
	const trunc = syscall.O_CREAT | syscall.O_WRONLY | syscall.O_TRUNC
	for _, tc := range []struct {
		name  string
		flags uint32
		peer  *filer_pb.Entry
		ok    bool
	}{
		{"a file", trunc, peerFile(nil), true},
		{"an empty file", trunc, peerFile(func(e *filer_pb.Entry) { e.Chunks, e.Attributes.FileSize = nil, 0 }), true},
		{"with O_APPEND as well", trunc | syscall.O_APPEND, peerFile(nil), true},
		{"without O_TRUNC", syscall.O_CREAT | syscall.O_WRONLY, peerFile(nil), false},
		// With writeback, O_EXCL does not go to the filer at the open either.
		{"with O_EXCL", trunc | syscall.O_EXCL, peerFile(nil), false},
		{"a file of someone else", trunc, peerFile(func(e *filer_pb.Entry) { e.Attributes.Uid, e.Attributes.Gid = 2001, 21 }), false},
		// The open would have kept what this create would replace.
		{"a file of someone else that its group may write", trunc, peerFile(func(e *filer_pb.Entry) { e.Attributes.Uid, e.Attributes.FileMode = 2001, 0o664 }), false},
		{"a file of another group", trunc, peerFile(func(e *filer_pb.Entry) { e.Attributes.Gid = 21 }), false},
		{"a file with another mode", trunc, peerFile(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o600 }), false},
		{"a file with extended attributes", trunc, peerFile(func(e *filer_pb.Entry) { e.Extended = map[string][]byte{"xattr-user.tag": []byte("a")} }), false},
		{"a file made read-only", trunc, peerFile(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o444 }), false},
		{"a file with the name of its owner", trunc, peerFile(func(e *filer_pb.Entry) { e.Attributes.UserName = "a" }), false},
		{"a file with the names of its groups", trunc, peerFile(func(e *filer_pb.Entry) { e.Attributes.GroupName = []string{"b"} }), false},
		{"a file with a lifetime", trunc, peerFile(func(e *filer_pb.Entry) { e.Attributes.TtlSec = 3600 }), false},
		{"a file sealed by a WORM rule", trunc, peerFile(func(e *filer_pb.Entry) { e.WormEnforcedAtTsNs = 1 }), false},
		{"a file with another name", trunc, peerFile(func(e *filer_pb.Entry) { e.HardLinkId, e.HardLinkCounter = []byte("link"), 2 }), false},
		{"a file with an object in remote storage", trunc, peerFile(func(e *filer_pb.Entry) { e.RemoteEntry = &filer_pb.RemoteEntry{StorageName: "s3", RemoteSize: 900} }), false},
		{"a symlink", trunc, peerFile(func(e *filer_pb.Entry) {
			e.Attributes.FileMode, e.Attributes.SymlinkTarget = uint32(1<<27)|0o777, "/elsewhere"
		}), false},
		{"a directory", trunc, peerFile(func(e *filer_pb.Entry) { e.IsDirectory, e.Attributes.FileMode = true, uint32(1<<31)|0o755 }), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fh, fake, mine := newTruncatingCreate(t, tc.flags)
			fake.put(tc.peer)

			code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0)
			if !tc.ok {
				if code == fuse.OK {
					t.Fatalf("flush = OK, stored %v", fake.stored())
				}
				if got := fake.stored(); !proto.Equal(got, tc.peer) {
					t.Fatalf("stored %v, want what was there: %v", got, tc.peer)
				}
				return
			}
			if code != fuse.OK {
				t.Fatalf("flush = %v, want OK", code)
			}
			if got, want := fake.conditions(), []filer_pb.WriteCondition_Kind{ifNotExists, ifEntryEqual}; !slices.Equal(got, want) {
				t.Fatalf("creates went out under %v, want %v", got, want)
			}
			requirePublished(t, wfs, fake.lostCreateFiler, fh, mine, filer.TotalSize(mine))
		})
	}
}

// An open that wrote nothing has no content to store last: it leaves what the
// other client wrote.
func TestTruncatingCreateWithoutContentKeepsAPeersContent(t *testing.T) {
	for _, tc := range []struct {
		name string
		peer *filer_pb.Entry
		ok   bool
	}{
		{"chunks", peerFile(nil), false},
		{"inline content", peerFile(func(e *filer_pb.Entry) { e.Chunks, e.Content, e.Attributes.FileSize = nil, []byte("peer"), 4 }), false},
		{"nothing", peerFile(func(e *filer_pb.Entry) { e.Chunks, e.Attributes.FileSize = nil, 0 }), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fh, fake, _ := newTruncatingCreate(t, syscall.O_CREAT|syscall.O_WRONLY|syscall.O_TRUNC)
			fh.UpdateEntry(func(e *filer_pb.Entry) { e.Chunks, e.Attributes.FileSize = nil, 0 })
			fake.put(tc.peer)
			if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); (code == fuse.OK) != tc.ok {
				t.Fatalf("flush = %v, want OK: %v", code, tc.ok)
			}
			if got := fake.stored(); !tc.ok && !proto.Equal(got, tc.peer) {
				t.Fatalf("stored %v, want what was there: %v", got, tc.peer)
			}
		})
	}
}

// newEmptyCreate opens /file as newTruncatingCreate does, and writes nothing.
func newEmptyCreate(t *testing.T, flags uint32) (wfs *WFS, fh *FileHandle, fake *conditionLogFiler) {
	t.Helper()
	wfs, fh, fake, _ = newTruncatingCreate(t, flags)
	fh.UpdateEntry(func(e *filer_pb.Entry) { e.Chunks, e.Attributes.FileSize = nil, 0 })
	return wfs, fh, fake
}

// Two clients run touch on a new file. The one that closes last has opened the other's
// file then: it leaves it as it is, and stores nothing.
func TestCreateThatWroteNothingGoesOnWithAPeersFile(t *testing.T) {
	const touch = syscall.O_CREAT | syscall.O_WRONLY
	empty := func(e *filer_pb.Entry) { e.Chunks, e.Attributes.FileSize = nil, 0 }
	for _, tc := range []struct {
		name  string
		flags uint32
		peer  *filer_pb.Entry
		here  func(*WFS, *FileHandle)
		ok    bool
	}{
		{"a file with content", touch, peerFile(nil), nil, true},
		{"an empty file", touch, peerFile(empty), nil, true},
		{"a file with inline content", touch, peerFile(func(e *filer_pb.Entry) { e.Chunks, e.Content, e.Attributes.FileSize = nil, []byte("peer"), 4 }), nil, true},
		{"a file with a lifetime and an attribute", touch, peerFile(func(e *filer_pb.Entry) {
			e.Attributes.TtlSec, e.Attributes.Crtime = 3600, time.Now().Unix()
			e.Extended = map[string][]byte{"xattr-user.tag": []byte("a")}
		}), nil, true},
		{"after a send whose answer was lost", touch, peerFile(nil), func(_ *WFS, fh *FileHandle) {
			fh.noteFailedFlush(nil, nil, peerFile(empty))
		}, true},
		{"an empty file, with O_APPEND", touch | syscall.O_APPEND, peerFile(empty), nil, true},
		{"a file with content, with O_APPEND", touch | syscall.O_APPEND, peerFile(nil), nil, false},
		{"a file with content, opened again with O_APPEND", touch, peerFile(nil), func(wfs *WFS, fh *FileHandle) {
			wfs.fhMap.AcquireFileHandle(wfs, fh.inode, nil, 0, 0, true)
		}, false},
		{"a file with content, that open closed", touch, peerFile(nil), func(wfs *WFS, fh *FileHandle) {
			_, open, _, _ := wfs.fhMap.AcquireFileHandle(wfs, fh.inode, nil, 0, 0, true)
			wfs.fhMap.ReleaseByHandle(open)
		}, true},
		{"with O_EXCL", touch | syscall.O_EXCL, peerFile(nil), nil, false},
		{"a file with another mode", touch, peerFile(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o666 }), nil, false},
		{"a file of another user", touch, peerFile(func(e *filer_pb.Entry) { e.Attributes.Uid = 2001 }), nil, false},
		{"a file of another group", touch, peerFile(func(e *filer_pb.Entry) { e.Attributes.Gid = 21 }), nil, false},
		{"a file sealed by a WORM rule", touch, peerFile(func(e *filer_pb.Entry) { e.WormEnforcedAtTsNs = 1 }), nil, false},
		{"a file with another name", touch, peerFile(func(e *filer_pb.Entry) { e.HardLinkId, e.HardLinkCounter = []byte("link"), 2 }), nil, false},
		{"a file with an object in remote storage", touch, peerFile(func(e *filer_pb.Entry) { e.RemoteEntry = &filer_pb.RemoteEntry{StorageName: "s3", RemoteSize: 900} }), nil, false},
		{"a file that S3 encrypted", touch, peerFile(func(e *filer_pb.Entry) { e.Chunks[0].SseType = filer_pb.SSEType_SSE_S3 }), nil, false},
		{"a directory", touch, peerFile(func(e *filer_pb.Entry) { e.IsDirectory = true }), nil, false},
		{"after a chmod here", touch, peerFile(nil), func(_ *WFS, fh *FileHandle) { fh.pendingAttrs = fuse.FATTR_MODE }, false},
		{"after content that was cut here", touch, peerFile(nil), func(_ *WFS, fh *FileHandle) { fh.dirtyContent = true }, false},
		{"after fallocate here", touch, peerFile(nil), func(_ *WFS, fh *FileHandle) {
			fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.FileSize = 100 })
		}, false},
		{"with writeback", touch, peerFile(nil), func(wfs *WFS, fh *FileHandle) {
			wfs.option.WritebackCache, fh.writebackContentError = true, new(atomic.Bool)
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fh, fake := newEmptyCreate(t, tc.flags)
			if tc.here != nil {
				tc.here(wfs, fh)
			}
			fake.put(tc.peer)

			code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0)
			if got := fake.stored(); !proto.Equal(got, tc.peer) {
				t.Fatalf("stored %v, want what was there: %v", got, tc.peer)
			}
			if !tc.ok {
				if code == fuse.OK {
					t.Fatal("flush = OK")
				}
				return
			}
			if code != fuse.OK {
				t.Fatalf("flush = %v, want OK", code)
			}
			requirePublished(t, wfs, fake.lostCreateFiler, fh, tc.peer.Chunks, filer.FileSize(tc.peer))
			if out := (&fuse.EntryOut{}); wfs.Lookup(nil, &fuse.InHeader{NodeId: 1}, "file", out) != fuse.OK || out.Size != filer.FileSize(tc.peer) || out.NodeId != fh.inode || out.Uid != 1000 {
				t.Fatalf("lookup shows inode %d of %d bytes of the user %d, want %d of %d of 1000", out.NodeId, out.Size, out.Uid, fh.inode, filer.FileSize(tc.peer))
			}
		})
	}
}

// The handle goes on as an open of that file: touch sets its times, and what is
// written goes into it. The kernel, which had an empty file, asks for it again.
func TestCreateGoesOnAfterItOpenedAPeersFile(t *testing.T) {
	wfs, fh, fake := newEmptyCreate(t, syscall.O_CREAT|syscall.O_WRONLY)
	dropped := make(chan uint64, 8)
	old := kernelInodeNotify
	kernelInodeNotify = func(_ *fuse.Server, inode uint64, offset, length int64) fuse.Status {
		if offset == 0 && length == -1 {
			dropped <- inode
		}
		return fuse.OK
	}
	t.Cleanup(func() { kernelInodeNotify = old })
	wfs.fuseServer = &fuse.Server{}
	fake.put(peerFile(nil))
	if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
		t.Fatalf("flush = %v, want OK", code)
	}
	select {
	case inode := <-dropped:
		if inode != fh.inode {
			t.Fatalf("the kernel dropped inode %d, want %d", inode, fh.inode)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the kernel keeps an empty file")
	}

	in := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: fh.inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 1000, Gid: 20}}}, Valid: fuse.FATTR_MTIME, Mtime: 77}}
	if code := wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
		t.Fatalf("setattr = %v", code)
	}
	if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
		t.Fatalf("flush of the time = %v, want OK", code)
	}
	if got := fake.stored(); got.Attributes.Mtime != 77 || got.Attributes.FileSize != 900 || got.Attributes.Inode != 99 {
		t.Fatalf("stored %v, want the other client's file with the time set here", got)
	}

	fh.UpdateEntry(func(e *filer_pb.Entry) { e.Chunks = append(e.Chunks, lostCreateChunk(3)) })
	fh.dirtyMetadata.Store(true)
	if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
		t.Fatalf("flush of a write = %v, want OK", code)
	}
	requirePublished(t, wfs, fake.lostCreateFiler, fh, append(peerFile(nil).Chunks, lostCreateChunk(3)), 900)
}

// The other client may have renamed its file away by the time this one looks. The
// name is free again then, for what was written here as well.
func TestCreateWhoseNameIsFreeAgain(t *testing.T) {
	const plain = syscall.O_CREAT | syscall.O_WRONLY
	for _, tc := range []struct {
		name  string
		wrote bool
	}{
		{"with content", true},
		{"without", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fh, fake, mine := newTruncatingCreate(t, plain)
			if !tc.wrote {
				mine = nil
				fh.UpdateEntry(func(e *filer_pb.Entry) { e.Chunks, e.Attributes.FileSize = nil, 0 })
			}
			fake.put(peerFile(nil))
			fake.refused = []*filer_pb.Entry{nil}
			if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
				t.Fatalf("flush = %v, want OK", code)
			}
			if got, want := fake.conditions(), []filer_pb.WriteCondition_Kind{ifNotExists, ifNotExists}; !slices.Equal(got, want) {
				t.Fatalf("creates went out under %v, want %v", got, want)
			}
			if got := fake.stored().Attributes; got.Inode == 99 || got.Uid != 2000 {
				t.Fatalf("stored %v, want the file made here", got)
			}
			requirePublished(t, wfs, fake.lostCreateFiler, fh, mine, filer.TotalSize(mine))
		})
	}
}

// The name may be free because the send whose answer was lost is what the other
// client renamed: the create is not sent once more.
func TestCreateThatMayBeStoredIsNotSentAgain(t *testing.T) {
	for _, wrote := range []bool{true, false} {
		wfs, fh, fake, _ := newTruncatingCreate(t, syscall.O_CREAT|syscall.O_WRONLY)
		if !wrote {
			fh.UpdateEntry(func(e *filer_pb.Entry) { e.Chunks, e.Attributes.FileSize = nil, 0 })
		}
		fake.lose.Store(1)
		fake.afterLost = func(s *lostCreateFiler) { s.put(peerFile(nil)) }
		fake.refused = []*filer_pb.Entry{nil}
		if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code == fuse.OK {
			t.Fatalf("wrote %v: flush = OK", wrote)
		}
		if got := fake.stored(); got != nil {
			t.Fatalf("wrote %v: stored %v once more", wrote, got)
		}
	}
}

// A second program here opens the file with O_TRUNC, or the one that made it cuts it
// to nothing. Nothing was written to it, so that is done to the other client's file.
func TestTruncateOfAnEmptyCreateEmptiesAPeersFile(t *testing.T) {
	const plain, trunc = syscall.O_CREAT | syscall.O_WRONLY, syscall.O_CREAT | syscall.O_WRONLY | syscall.O_TRUNC
	for _, tc := range []struct {
		name     string
		flags    uint32
		wrote    bool
		byHandle bool
		size     uint64
		peer     *filer_pb.Entry
		ok       bool
	}{
		{"opened with O_TRUNC", trunc, false, false, 0, peerFile(nil), true},
		{"opened without", plain, false, false, 0, peerFile(nil), true},
		{"through the handle", plain, false, true, 0, peerFile(nil), true},
		{"with content", trunc, true, false, 0, peerFile(nil), true},
		{"opened without, with content", plain, true, false, 0, peerFile(nil), false},
		{"to a size", trunc, false, false, 10, peerFile(nil), false},
		{"with O_EXCL", trunc | syscall.O_EXCL, false, false, 0, peerFile(nil), false},
		{"a file with another mode", trunc, false, false, 0, peerFile(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o600 }), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fh, fake, _ := newTruncatingCreate(t, tc.flags)
			if !tc.wrote {
				fh.UpdateEntry(func(e *filer_pb.Entry) { e.Chunks, e.Attributes.FileSize = nil, 0 })
			}
			fake.put(tc.peer)
			in := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: fh.inode}, Valid: fuse.FATTR_SIZE, Size: tc.size}}
			if tc.byHandle {
				in.Valid, in.Fh = in.Valid|fuse.FATTR_FH, uint64(fh.fh)
			}
			code := wfs.SetAttr(nil, in, &fuse.AttrOut{})
			if !tc.ok {
				if code == fuse.OK {
					t.Fatal("setattr = OK")
				}
				if got := fake.stored(); !proto.Equal(got, tc.peer) {
					t.Fatalf("stored %v, want what was there: %v", got, tc.peer)
				}
				return
			}
			if code != fuse.OK {
				t.Fatalf("setattr = %v, want OK", code)
			}
			if got := fake.stored(); filer.FileSize(got) != 0 || len(got.Chunks) > 0 || got.Attributes.Inode != 99 {
				t.Fatalf("stored %v, want the other client's file, empty", got)
			}
			requirePublished(t, wfs, fake.lostCreateFiler, fh, nil, 0)
		})
	}
}

// The other client may have renamed its file away, or changed it once more, by
// the time this one looks or sends again.
func TestTruncatingCreateWhileTheNameChanges(t *testing.T) {
	const trunc = syscall.O_CREAT | syscall.O_WRONLY | syscall.O_TRUNC
	changed := func(key uint64) *filer_pb.Entry {
		return peerFile(func(e *filer_pb.Entry) { e.Chunks[0].Fid.FileKey = key })
	}
	for _, tc := range []struct {
		name            string
		looked, refused []*filer_pb.Entry
		want            []filer_pb.WriteCondition_Kind
		replaces        bool // or is a file of its own, with a number of its own
	}{
		{"gone when it looks", nil, []*filer_pb.Entry{nil},
			[]filer_pb.WriteCondition_Kind{ifNotExists, ifNotExists}, false},
		{"gone after it looked", []*filer_pb.Entry{nil}, nil,
			[]filer_pb.WriteCondition_Kind{ifNotExists, ifEntryEqual, ifNotExists}, false},
		{"changed after it looked", []*filer_pb.Entry{changed(20), changed(21)}, nil,
			[]filer_pb.WriteCondition_Kind{ifNotExists, ifEntryEqual, ifEntryEqual, ifEntryEqual}, true},
		{"gone and made again", []*filer_pb.Entry{changed(20)}, []*filer_pb.Entry{nil},
			[]filer_pb.WriteCondition_Kind{ifNotExists, ifNotExists, ifEntryEqual}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fh, fake, mine := newTruncatingCreate(t, trunc)
			fake.put(peerFile(nil))
			fake.looked, fake.refused = tc.looked, tc.refused

			if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
				t.Fatalf("flush = %v, want OK", code)
			}
			if got := fake.conditions(); !slices.Equal(got, tc.want) {
				t.Fatalf("creates went out under %v, want %v", got, tc.want)
			}
			if got := fake.stored().Attributes.Inode; (got == peerFile(nil).Attributes.Inode) != tc.replaces {
				t.Fatalf("the file has the number %d, replaces the other client's: %v", got, tc.replaces)
			}
			requirePublished(t, wfs, fake.lostCreateFiler, fh, mine, filer.TotalSize(mine))
		})
	}
}

// The send that goes over the other client's file is stored and its answer is
// lost. The file has that one's number then, and is the create's all the same: for
// the same flush, and for the next one if no filer answers this one any more.
func TestTruncatingCreateOverAFileWhoseAnswerWasLost(t *testing.T) {
	noNumber := func(e *filer_pb.Entry) { e.Attributes.Inode = 0 }
	for _, tc := range []struct {
		name  string
		peers func(*filer_pb.Entry)
		stops bool
	}{
		{"and the filer goes on", nil, false},
		{"and the filer stops", nil, true},
		{"over one that an old filer stored, and the filer goes on", noNumber, false},
		{"over one that an old filer stored, and the filer stops", noNumber, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fh, fake, mine := newTruncatingCreate(t, syscall.O_CREAT|syscall.O_WRONLY|syscall.O_TRUNC)
			fake.put(peerFile(tc.peers))
			fake.lose.Store(1)
			fake.afterLost = func(s *lostCreateFiler) { s.stalled.Store(tc.stops) }
			code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0)
			if tc.stops {
				if code == fuse.OK {
					t.Fatal("flush = OK without an answer")
				}
				fake.stalled.Store(false)
				code = wfs.doFlush(context.Background(), fh, 0, 0, false, 0)
			}
			if code != fuse.OK {
				t.Fatalf("flush = %v, want OK", code)
			}
			requirePublished(t, wfs, fake.lostCreateFiler, fh, mine, filer.TotalSize(mine))
		})
	}
}

// With the answer of a send lost, the file may be that send with a write of
// another client since, which was acknowledged. The create does not go over it.
func TestTruncatingCreateWhoseAnswerWasLostKeepsAPeersChange(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*filer_pb.Entry)
	}{
		{"a write", func(e *filer_pb.Entry) {
			e.Chunks = append(e.Chunks, lostCreateChunk(2))
			e.Attributes.FileSize = 200
		}},
		{"the name of its owner", func(e *filer_pb.Entry) { e.Attributes.UserName = "a" }},
		{"the names of its groups", func(e *filer_pb.Entry) { e.Attributes.GroupName = []string{"b"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fh, fake, _ := newTruncatingCreate(t, syscall.O_CREAT|syscall.O_WRONLY|syscall.O_TRUNC)
			fake.lose.Store(1)
			var peers *filer_pb.Entry
			fake.afterLost = func(s *lostCreateFiler) {
				peers = s.stored()
				tc.change(peers)
				s.put(peers)
			}
			if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code == fuse.OK {
				t.Fatal("flush = OK over a peer's acknowledged change")
			}
			if got := fake.stored(); !proto.Equal(got, peers) {
				t.Fatalf("stored %v, want the peer's %v", got, peers)
			}
		})
	}
}

// The handle goes on after a flush that went over another client's file: what
// it writes next is stored over its own, and it stays the file at the name. The
// file keeps the number it had, by which a rename elsewhere finds the handle.
func TestTruncatingCreateGoesOnAfterItWentOverAFile(t *testing.T) {
	wfs, fh, fake, mine := newTruncatingCreate(t, syscall.O_CREAT|syscall.O_WRONLY|syscall.O_TRUNC)
	fake.put(peerFile(nil))
	if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
		t.Fatalf("flush = %v, want OK", code)
	}
	if out := (&fuse.EntryOut{}); wfs.Lookup(nil, &fuse.InHeader{NodeId: 1}, "file", out) != fuse.OK || out.Size != 100 {
		t.Fatalf("lookup shows %d bytes, want 100", out.Size)
	}
	mine = append(mine, lostCreateChunk(2))
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, mine[1])
		e.Attributes.FileSize = 200
	})
	fh.dirtyMetadata.Store(true)
	if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
		t.Fatalf("second flush = %v, want OK", code)
	}
	if got, want := fake.conditions(), []filer_pb.WriteCondition_Kind{ifNotExists, ifEntryEqual, ifEntryEqual}; !slices.Equal(got, want) {
		t.Fatalf("creates went out under %v, want %v", got, want)
	}
	requirePublished(t, wfs, fake.lostCreateFiler, fh, mine, 200)
	if got := fh.FullPath(); got != util.FullPath("/file") {
		t.Fatalf("the handle is at %q, want /file", got)
	}
	now := fake.stored()
	wfs.onEntryInvalidation(meta_cache.EntryInvalidation{Path: "/file", RenamedTo: "/moved", TsNs: time.Now().UnixNano(),
		Inode: now.Attributes.Inode, Crtime: now.Attributes.Crtime, Signatures: []int32{77}})
	if got := fh.FullPath(); got != util.FullPath("/moved") {
		t.Fatalf("the handle is at %q after its file was renamed to /moved", got)
	}
}

// The open passes on how it was made, and by whom.
func TestCreateRemembersATruncatingOpen(t *testing.T) {
	for _, tc := range []struct {
		name  string
		flags uint32
		want  bool
	}{
		{"with O_TRUNC", syscall.O_CREAT | syscall.O_WRONLY | syscall.O_TRUNC, true},
		{"without", syscall.O_CREAT | syscall.O_WRONLY, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, _ := newCreateTestWFS(t)
			opener := fuse.Owner{Uid: 1000, Gid: 20}
			in := &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: opener}}, Flags: tc.flags, Mode: 0o644}
			out := &fuse.CreateOut{}
			if code := wfs.Create(nil, in, "new", out); code != fuse.OK {
				t.Fatalf("create = %v", code)
			}
			fh := wfs.GetHandle(FileHandleId(out.Fh))
			if fh.baseEntry.Load() != nil {
				t.Fatal("the create is published already: the test did not run the path it models")
			}
			if got := fh.truncatedBy; (got != nil) != tc.want || got != nil && *got != opener {
				t.Fatalf("the handle has %v as who truncates, want %v by %v", got, tc.want, opener)
			}
			if fh.createFlags != tc.flags {
				t.Fatalf("the handle has flags %o, want %o", fh.createFlags, tc.flags)
			}
		})
	}
}
