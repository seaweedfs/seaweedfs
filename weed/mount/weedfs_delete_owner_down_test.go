//go:build !freebsd

package mount

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// removeKinds are the calls that take the name "in" from the mount's root.
var removeKinds = []struct {
	name    string
	dir     bool // "in" is a directory
	renames bool // to "out"
	call    func(wfs *WFS) fuse.Status
}{
	{"unlink", false, false, func(wfs *WFS) fuse.Status { return wfs.Unlink(make(chan struct{}), rootHeader(), "in") }},
	{"rmdir", true, false, func(wfs *WFS) fuse.Status { return wfs.Rmdir(make(chan struct{}), rootHeader(), "in") }},
	{"rename", false, true, func(wfs *WFS) fuse.Status { return renameFile(wfs, 1, 1, "in", "out") }},
	{"rename of a directory", true, true, func(wfs *WFS) fuse.Status { return renameFile(wfs, 1, 1, "in", "out") }},
	{"rename to a free name", false, true, func(wfs *WFS) fuse.Status { return renameWithFlags(wfs, 1, "in", "out", RenameNoReplace) }},
}

func rootHeader() *fuse.InHeader {
	return &fuse.InHeader{NodeId: 1, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}}
}

// ownerDownRemoveMount is a mount whose mutation stream answers deletes and
// renames with fail, rendered as the filer's stream handler renders an error,
// after the write owner has made the change when ownerMade is set. The unary
// call reaches a filer on the same store.
func ownerDownRemoveMount(t *testing.T, dir bool, fail error, ownerMade bool) (*WFS, *renameRaceFiler, *atomic.Int32) {
	t.Helper()
	store := newLostRenameStore()
	store.capabilities = []string{filer_pb.CapabilityRenameNoReplace}
	entry := lostRenameFile("in", lostRenameInode)
	if dir {
		entry.IsDirectory, entry.Content = true, nil
		entry.Attributes.FileMode, entry.Attributes.FileSize = uint32(0o755|1<<31), 0
	}
	wfs := newLostRenameWFS(t, store, []*lostRenameFiler{{renameRaceFiler: store}}, entry)
	streamed := new(atomic.Int32)
	wfs.streamMutate = answeringMux(t, wfs, func(req *filer_pb.StreamMutateEntryRequest) *filer_pb.StreamMutateEntryResponse {
		streamed.Add(1)
		resp := &filer_pb.StreamMutateEntryResponse{IsLast: true, Error: fail.Error(), Errno: int32(syscall.EIO)}
		var err error
		if r := req.GetRenameRequest(); r != nil {
			resp.Response = &filer_pb.StreamMutateEntryResponse_RenameResponse{RenameResponse: &filer_pb.StreamRenameEntryResponse{}}
			if ownerMade {
				err = store.StreamRenameEntry(r, silentRenameStream{})
			}
		} else {
			resp.Response = &filer_pb.StreamMutateEntryResponse_DeleteResponse{DeleteResponse: &filer_pb.DeleteEntryResponse{Error: fail.Error()}}
			if ownerMade {
				_, err = store.DeleteEntry(context.Background(), req.GetDeleteRequest())
			}
		}
		if err != nil {
			t.Errorf("the owner's change: %v", err)
		}
		return resp
	})
	return wfs, store, streamed
}

// The filer could not pass a delete or a rename on to the entry's write owner.
// That lasts until the lock ring names another owner, so it goes out again over
// the unary call, whose retries wait for it, and does not fail the caller.
func TestRemovalIsSentAgainWhenItsWriteOwnerIsDown(t *testing.T) {
	for _, down := range []error{
		status.Error(codes.Unavailable, `connection error: desc = "transport: Error while dialing: dial tcp 127.0.0.1:18888: connect: connection refused"`),
		status.Error(codes.Canceled, "grpc: the client connection is closing"),
	} {
		for _, tc := range removeKinds {
			t.Run(tc.name+" "+status.Code(down).String(), func(t *testing.T) {
				wfs, store, streamed := ownerDownRemoveMount(t, tc.dir, down, false)
				if st := tc.call(wfs); st != fuse.OK {
					t.Fatalf("%s = %v, want OK", tc.name, st)
				}
				if streamed.Load() != 1 || store.stored("/in") != nil || tc.renames != (store.stored("/out") != nil) {
					t.Fatalf("sent %d times on the stream, stored /in %v, /out %v", streamed.Load(), store.stored("/in"), store.stored("/out"))
				}
			})
		}
	}
}

// The write owner made the change and went away before it answered: the second
// send finds the name gone. That is the call's own doing, no failure.
func TestRemovalItsWriteOwnerMadeBeforeItWentDownSucceeds(t *testing.T) {
	gone := status.Error(codes.Unavailable, "error reading from server: EOF")
	for _, tc := range removeKinds {
		t.Run(tc.name, func(t *testing.T) {
			wfs, _, _ := ownerDownRemoveMount(t, tc.dir, gone, true)
			if st := tc.call(wfs); st != fuse.OK {
				t.Fatalf("%s = %v, want OK", tc.name, st)
			}
			if tc.renames {
				checkMovedLocally(t, wfs, "in", "out", lostRenameInode)
			}
		})
	}
}

// notOwnerErr is the refusal of a filer that is not the entry's write owner.
// It has changed nothing.
var notOwnerErr = func() error {
	st, err := status.New(codes.Unavailable, filer_pb.NotWriteOwnerMessage+"/in: 127.0.0.1:8888 is").
		WithDetails(&errdetails.ErrorInfo{Reason: filer_pb.NotWriteOwnerReason, Domain: "seaweedfs"})
	if err != nil {
		panic(err)
	}
	return st.Err()
}()

// failingOnce fails the first delete or rename it gets with fail, after what
// happened to the name meanwhile.
type failingOnce struct {
	filer_pb.SeaweedFilerServer
	fail      error
	meanwhile func()
	once      sync.Once
}

func (s *failingOnce) first() (err error) {
	s.once.Do(func() {
		s.meanwhile()
		err = s.fail
	})
	return err
}

func (s *failingOnce) DeleteEntry(ctx context.Context, r *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	if err := s.first(); err != nil {
		return nil, err
	}
	return s.SeaweedFilerServer.DeleteEntry(ctx, r)
}

func (s *failingOnce) StreamRenameEntry(r *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer) error {
	if err := s.first(); err != nil {
		return err
	}
	return s.SeaweedFilerServer.StreamRenameEntry(r, stream)
}

// The second send of an open file's delete finds no file. If the owner had
// deleted it before it went away, the handle is one of a deleted file. If the
// first send was refused, another client has taken the name from the file, which
// lives on under another one.
func TestUnlinkSentAgainFindsNoFile(t *testing.T) {
	for _, tc := range []struct {
		name    string
		fail    error
		deleted bool
	}{
		{"its owner deleted it", status.Error(codes.Unavailable, "error reading from server: EOF"), true},
		{"another client renamed it", notOwnerErr, false},
	} {
		for _, first := range []string{"stream", "unary"} {
			t.Run(tc.name+", "+first, func(t *testing.T) {
				wfs, fake, fh, _ := openLinkTestFile(t)
				wfs.answersTell.Store(true)
				nameGoes := func() {
					if _, err := fake.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/", Name: "tmp"}); err != nil {
						t.Errorf("the name goes: %v", err)
					}
				}
				if first == "stream" {
					wfs.streamMutate = answeringMux(t, wfs, func(*filer_pb.StreamMutateEntryRequest) *filer_pb.StreamMutateEntryResponse {
						nameGoes()
						return &filer_pb.StreamMutateEntryResponse{IsLast: true, Error: tc.fail.Error(), Errno: int32(syscall.EIO),
							Response: &filer_pb.StreamMutateEntryResponse_DeleteResponse{DeleteResponse: &filer_pb.DeleteEntryResponse{Error: tc.fail.Error()}}}
					})
				} else {
					startFakeFiler(t, wfs, &failingOnce{SeaweedFilerServer: fake, fail: tc.fail, meanwhile: nameGoes})
				}
				if st := wfs.Unlink(make(chan struct{}), &fuse.InHeader{NodeId: 1}, "tmp"); st != fuse.OK {
					t.Fatalf("unlink = %v, want OK", st)
				}
				if fh.isDeleted != tc.deleted {
					t.Fatalf("the handle is marked deleted: %v, want %v", fh.isDeleted, tc.deleted)
				}
			})
		}
	}
}

// A filer that is not the write owner has moved nothing, so what the second
// send of the rename is told stands.
func TestRenameRefusedAfterNotWriteOwnerKeepsItsError(t *testing.T) {
	t.Run("stream", func(t *testing.T) {
		wfs, store, streamed := ownerDownRemoveMount(t, false, notOwnerErr, false)
		store.swapEntries(map[util.FullPath]*filer_pb.Entry{}) // another client removed the file
		if st := renameFile(wfs, 1, 1, "in", "out"); st != fuse.ENOENT || streamed.Load() != 1 {
			t.Fatalf("rename = %v after %d sends on the stream, want ENOENT", st, streamed.Load())
		}
	})
	t.Run("unary", func(t *testing.T) {
		store := newLostRenameStore()
		wfs := newLostRenameWFS(t, store, nil, lostRenameFile("in", lostRenameInode))
		startFakeFiler(t, wfs, &failingOnce{SeaweedFilerServer: &lostRenameFiler{renameRaceFiler: store}, fail: notOwnerErr,
			meanwhile: func() { store.swapEntries(map[util.FullPath]*filer_pb.Entry{}) }})
		if st := renameFile(wfs, 1, 1, "in", "out"); st != fuse.ENOENT {
			t.Fatalf("rename = %v, want ENOENT", st)
		}
	})
}

// The first send got no answer, and the filer's store refused the second for a
// concurrent write. When the third finds the file at neither name, the first
// may still have moved it.
func TestRenameSentAgainAfterAConflictKeepsALostAnswer(t *testing.T) {
	gone := status.Error(codes.Unavailable, "error reading from server: EOF")
	conflictOnce := func(store *renameRaceFiler) *failingOnce {
		return &failingOnce{SeaweedFilerServer: &lostRenameFiler{renameRaceFiler: store},
			fail:      fmt.Errorf("//in move commit error: %w", filer.ErrTransactionConflict),
			meanwhile: func() { store.swapEntries(map[util.FullPath]*filer_pb.Entry{}) }}
	}
	t.Run("stream", func(t *testing.T) {
		wfs, store, streamed := ownerDownRemoveMount(t, false, gone, false)
		startFakeFiler(t, wfs, conflictOnce(store))
		if st := renameFile(wfs, 1, 1, "in", "out"); st != fuse.EIO || streamed.Load() != 1 {
			t.Fatalf("rename = %v after %d sends on the stream, want EIO after one", st, streamed.Load())
		}
	})
	t.Run("unary", func(t *testing.T) {
		store := newLostRenameStore()
		wfs := newLostRenameWFS(t, store, nil, lostRenameFile("in", lostRenameInode))
		var lost atomic.Bool
		first := &failingOnce{SeaweedFilerServer: &lostRenameFiler{renameRaceFiler: store}, fail: gone, meanwhile: func() { lost.Store(true) }}
		wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, first), listenFiler(t, conflictOnce(store))}
		if st := renameFile(wfs, 1, 1, "in", "out"); st != fuse.EIO || !lost.Load() || store.stored("/in") != nil {
			t.Fatalf("rename = %v, want EIO after a lost answer and a conflict", st)
		}
	})
}

// A refusal over the stream is the filer's answer and stays final, also when
// its message names a path with a word that a connection failure has.
func TestRemovalRefusedOnTheStreamIsNotSentAgain(t *testing.T) {
	for _, tc := range removeKinds {
		t.Run(tc.name, func(t *testing.T) {
			wfs, store, streamed := ownerDownRemoveMount(t, tc.dir, status.Error(codes.PermissionDenied, "not for this mount: /transport/in"), false)
			if st := tc.call(wfs); st == fuse.OK {
				t.Fatalf("%s succeeded", tc.name)
			}
			if streamed.Load() != 1 || store.stored("/in") == nil {
				t.Fatalf("sent %d times on the stream, stored %v", streamed.Load(), store.stored("/in"))
			}
		})
	}
}

// The second send of a rename that must not replace its target still says so.
func TestRenameSentAgainDoesNotReplaceItsTarget(t *testing.T) {
	down := status.Error(codes.Unavailable, "error reading from server: EOF")
	wfs, store, streamed := ownerDownRemoveMount(t, false, down, false)
	target := lostRenameFile("out", lostRenameInode+1)
	store.mu.Lock()
	store.entries["/out"] = target // another client's, which this mount does not know
	store.mu.Unlock()
	st := renameWithFlags(wfs, 1, "in", "out", RenameNoReplace)
	if st == fuse.OK || streamed.Load() != 1 {
		t.Fatalf("rename = %v after %d sends on the stream, want a failure after one", st, streamed.Load())
	}
	if in, out := store.stored("/in"), store.stored("/out"); in == nil || out.GetAttributes().GetInode() != target.Attributes.Inode {
		t.Fatalf("stored /in %v, /out %v, want both as they were", in, out)
	}
}

// The write owner made the delete and went away before it answered, and another
// client put something at the name. That is not what the call removes.
func TestRemovalSentAgainLeavesWhatAnotherClientPutThere(t *testing.T) {
	gone := status.Error(codes.Unavailable, "error reading from server: EOF")
	for _, tc := range removeKinds {
		if tc.renames {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			wfs, store, streamed := ownerDownRemoveMount(t, tc.dir, gone, true)
			other := lostRenameFile("in", lostRenameInode+1)
			if tc.dir {
				other.IsDirectory, other.Content = true, nil
				other.Attributes.FileMode, other.Attributes.FileSize = uint32(0o755|1<<31), 0
			}
			wfs.streamMutate = answeringMux(t, wfs, func(req *filer_pb.StreamMutateEntryRequest) *filer_pb.StreamMutateEntryResponse {
				streamed.Add(1)
				store.mu.Lock()
				store.entries["/in"] = other
				store.mu.Unlock()
				return &filer_pb.StreamMutateEntryResponse{IsLast: true, Error: gone.Error(), Errno: int32(syscall.EIO),
					Response: &filer_pb.StreamMutateEntryResponse_DeleteResponse{DeleteResponse: &filer_pb.DeleteEntryResponse{Error: gone.Error()}}}
			})
			if st := tc.call(wfs); st != fuse.OK || streamed.Load() != 1 {
				t.Fatalf("%s = %v after %d sends on the stream, want OK after one", tc.name, st, streamed.Load())
			}
			if now := store.stored("/in"); now.GetAttributes().GetInode() != lostRenameInode+1 {
				t.Fatalf("the name has %v, want what the other client put there", now)
			}
		})
	}
}

// The answer to the unlink of a hard link is lost, and with it the position of
// the change. A lookup of another name answers with the commit stamp of the
// content, which the cache has already, and with the new count.
func TestUnlinkWithoutAnAnswerCountsTheLinks(t *testing.T) {
	unlink := func(t *testing.T, wfs *WFS, name string) {
		t.Helper()
		if st := wfs.Unlink(make(chan struct{}), &fuse.InHeader{NodeId: 1}, name); st != fuse.OK {
			t.Fatalf("unlink %s = %v, want OK", name, st)
		}
	}
	lose := func(t *testing.T, wfs *WFS, fake *hardLinkFiler, name string) {
		t.Helper()
		fake.mu.Lock()
		fake.loseDeleteAnswer = true
		fake.mu.Unlock()
		unlink(t, wfs, name)
	}
	for _, tc := range []struct {
		name  string
		run   func(t *testing.T, wfs *WFS, fake *hardLinkFiler)
		links int32
	}{
		{"one", func(t *testing.T, wfs *WFS, fake *hardLinkFiler) { lose(t, wfs, fake, "tmp") }, 2},
		{"two", func(t *testing.T, wfs *WFS, fake *hardLinkFiler) {
			lose(t, wfs, fake, "tmp")
			lose(t, wfs, fake, "b")
		}, 1},
		{"after one with an answer", func(t *testing.T, wfs *WFS, fake *hardLinkFiler) {
			unlink(t, wfs, "b")
			lose(t, wfs, fake, "tmp")
		}, 1},
		{"while another client links the file", func(t *testing.T, wfs *WFS, fake *hardLinkFiler) {
			unlink(t, wfs, "b")
			var once sync.Once
			fake.lookupAnswered = func(name string) {
				if name != "a" {
					return
				}
				once.Do(func() {
					fake.mu.Lock()
					linked := fake.resolve("a")
					linked.Name = "c"
					linked.HardLinkCounter++
					linked = fake.store(linked)
					fake.mu.Unlock()
					event := metadataCreateEvent("/", linked)
					event.TsNs = linked.CommitTsNs
					if err := wfs.applyLocalMetadataEvent(context.Background(), event); err != nil {
						t.Errorf("the other client's link: %v", err)
					}
				})
			}
			lose(t, wfs, fake, "tmp")
		}, 2},
		{"while the event of another client's earlier unlink arrives", func(t *testing.T, wfs *WFS, fake *hardLinkFiler) {
			removed, err := fake.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/", Name: "b"})
			if err != nil {
				t.Fatal(err)
			}
			var once sync.Once
			fake.lookupAnswered = func(name string) {
				if name != "a" {
					return
				}
				once.Do(func() {
					if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), removed.MetadataEvent, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
						t.Errorf("the other client's unlink: %v", err)
					}
				})
			}
			lose(t, wfs, fake, "tmp")
		}, 1},
		{"after another client's unlink not heard of", func(t *testing.T, wfs *WFS, fake *hardLinkFiler) {
			if _, err := fake.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/", Name: "b"}); err != nil {
				t.Fatal(err)
			}
			lose(t, wfs, fake, "tmp")
		}, 1},
		{"after another client's link not heard of, and the next lookup fails", func(t *testing.T, wfs *WFS, fake *hardLinkFiler) {
			unlink(t, wfs, "b")
			fake.mu.Lock()
			linked := fake.resolve("a")
			linked.Name = "c"
			linked.HardLinkCounter++
			fake.store(linked)
			fake.mu.Unlock()
			var once sync.Once
			fake.lookupAnswered = func(name string) {
				if name != "a" {
					return
				}
				once.Do(func() {
					fake.mu.Lock()
					defer fake.mu.Unlock()
					fake.failName, fake.failLookups = "a", 1
				})
			}
			lose(t, wfs, fake, "tmp")
		}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fake, fh, inode := openLinkTestFile(t)
			fake.position = 1
			wfs.inodeToPath.MarkChildrenCached("/")
			doLink(t, wfs, inode, "a")
			doLink(t, wfs, inode, "b")
			tc.run(t, wfs, fake)
			if stored := fake.resolve("a").HardLinkCounter; stored != tc.links {
				t.Fatalf("the filer has %d links, want %d", stored, tc.links)
			}
			if cached := cachedLink(t, wfs, "/a").HardLinkCounter; cached != tc.links {
				t.Errorf("the cache has %d links, want %d", cached, tc.links)
			}
			if held := fh.GetEntry().GetEntry().HardLinkCounter; held != tc.links {
				t.Errorf("the open file has %d links, want %d", held, tc.links)
			}
		})
	}
}
