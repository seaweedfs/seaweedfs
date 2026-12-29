//go:build !freebsd

package mount

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// lostDeleteFiler gives no answer to the first delete, which it does all the same
// if arrives is set. By the time the mount sends the delete again, another client
// has stored refill, if any. The next lookup fails with lookErr, if set, or
// shows earlier, what a filer whose store is behind still has at the name. It
// imports remote, if set, unless told not to, as one under a remote mount does.
type lostDeleteFiler struct {
	*hardLinkFiler
	arrives bool
	refill  *filer_pb.Entry
	lookErr error
	earlier *filer_pb.Entry
	remote  *filer_pb.Entry
	deletes atomic.Int32
	looks   atomic.Int32
}

func (s *lostDeleteFiler) LookupDirectoryEntry(ctx context.Context, r *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if s.deletes.Load() > 0 && s.looks.Add(1) == 1 {
		if s.remote != nil && !r.SkipRemoteFetch {
			return &filer_pb.LookupDirectoryEntryResponse{Entry: s.remote}, nil
		}
		if s.lookErr != nil {
			return nil, s.lookErr
		}
		if s.earlier != nil {
			return &filer_pb.LookupDirectoryEntryResponse{Entry: s.earlier}, nil
		}
	}
	return s.hardLinkFiler.LookupDirectoryEntry(ctx, r)
}

func (s *lostDeleteFiler) DeleteEntry(ctx context.Context, r *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	if s.deletes.Add(1) > 1 {
		return s.hardLinkFiler.DeleteEntry(ctx, r)
	}
	if s.arrives {
		if _, err := s.hardLinkFiler.DeleteEntry(ctx, r); err != nil {
			return nil, err
		}
	}
	if s.refill != nil {
		s.mu.Lock()
		s.store(s.refill)
		s.mu.Unlock()
	}
	return nil, status.Error(codes.Unavailable, "connection lost")
}

// StreamMutateEntry serves deletes. One without an answer ends the stream.
func (s *lostDeleteFiler) StreamMutateEntry(stream filer_pb.SeaweedFiler_StreamMutateEntryServer) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		resp, err := s.DeleteEntry(stream.Context(), req.GetDeleteRequest())
		if err != nil {
			return err
		}
		if err := stream.Send(&filer_pb.StreamMutateEntryResponse{RequestId: req.RequestId, IsLast: true,
			Response: &filer_pb.StreamMutateEntryResponse_DeleteResponse{DeleteResponse: resp}}); err != nil {
			return err
		}
	}
}

// A delete that got no answer is sent again, to remove what it was meant for if
// the first one did not arrive. What another client has put at the name by then
// stays, and this mount finds it there.
func TestDeleteSentAgain(t *testing.T) {
	for _, directory := range []bool{false, true} {
		for _, overStream := range []bool{false, true} {
			for _, c := range []struct {
				name              string
				arrives, refilled bool
				lookErr           error
				earlier           bool
			}{
				{name: "nothing arrived"},
				{name: "nothing arrived, and the filer is behind", lookErr: status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())},
				{name: "nothing arrived, and the filer shows an earlier one", earlier: true},
				{name: "done", arrives: true},
				{name: "done, and the name taken", arrives: true, refilled: true},
				{name: "done, the name taken, and the first look at it fails", arrives: true, refilled: true, lookErr: status.Error(codes.Unavailable, "filer restarting")},
			} {
				if (c.lookErr != nil || c.earlier) && (directory || overStream) {
					continue // the same for all
				}
				t.Run(fmt.Sprintf("%s, directory %v, over the stream %v", c.name, directory, overStream), func(t *testing.T) {
					wfs, stored, _, _ := openPeerUnlinkTestFile(t)
					entry := func(inode, chunk uint64) *filer_pb.Entry {
						e := smallFile("x", inode, chunk)
						if directory {
							e.IsDirectory, e.Chunks, e.Attributes.FileSize = true, nil, 0
							e.Attributes.FileMode = uint32(0o700) | uint32(1)<<31
						}
						return e
					}
					stored.mu.Lock()
					stored.store(entry(43, 50))
					stored.mu.Unlock()
					knowNames(t, wfs, stored, "x")

					fake := &lostDeleteFiler{hardLinkFiler: stored, arrives: c.arrives, lookErr: c.lookErr}
					if c.refilled {
						fake.refill = entry(44, 60)
					}
					if status.Code(c.lookErr) == codes.NotFound {
						fake.remote = entry(45, 50)
					}
					if c.earlier {
						fake.earlier = entry(42, 40)
						fake.earlier.CommitTsNs = 1
					}
					startFakeFiler(t, wfs, fake)
					if overStream {
						wfs.streamMutate = newStreamMutateMux(wfs)
						t.Cleanup(wfs.streamMutate.Close)
					}
					header, remove := rootCaller(), wfs.Unlink
					if directory {
						remove = wfs.Rmdir
					}
					if code := remove(make(chan struct{}), &header, "x"); code != fuse.OK {
						t.Fatalf("remove: %v", code)
					}

					now, out := stored.stored("x"), &fuse.EntryOut{}
					found := wfs.Lookup(make(chan struct{}), &header, "x", out)
					if !c.refilled {
						if now != nil || found != fuse.ENOENT {
							t.Errorf("the name has %v, and a lookup finds %v", now, found)
						}
						return
					}
					if now.GetAttributes().GetInode() != 44 {
						t.Errorf("the name has %v, want what the other client put there", now)
					}
					if found != fuse.OK || out.Attr.Ino == 43 {
						t.Errorf("a lookup of what the other client put there: %v, inode %d", found, out.Attr.Ino)
					}
				})
			}
		}
	}
}

// A delete that the stream did not send is the first one. It removes what the
// filer has at the name, though that is another file than this mount knows of.
func TestDeleteThatTheStreamDidNotSend(t *testing.T) {
	wfs, stored, _, _ := openPeerUnlinkTestFile(t)
	put := func(inode, chunk uint64) {
		stored.mu.Lock()
		defer stored.mu.Unlock()
		stored.store(smallFile("x", inode, chunk))
	}
	put(43, 50)
	knowNames(t, wfs, stored, "x")
	put(44, 60)

	wfs.streamMutate = newStreamMutateMux(wfs)
	wfs.streamMutate.Close()
	unlinkInRoot(t, wfs, "x")
	if now := stored.stored("x"); now != nil {
		t.Errorf("the name still has %v", now)
	}
}
