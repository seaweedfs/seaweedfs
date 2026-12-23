package mount

import (
	"context"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// createKinds are the calls that send their create when they are made.
var createKinds = []struct {
	name string
	call func(wfs *WFS, name string) fuse.Status
}{
	{"mkdir", func(wfs *WFS, name string) fuse.Status {
		return wfs.Mkdir(make(chan struct{}), mkdirIn(), name, &fuse.EntryOut{})
	}},
	{"create", func(wfs *WFS, name string) fuse.Status {
		return wfs.Create(make(chan struct{}), createIn(syscall.O_WRONLY|syscall.O_CREAT|syscall.O_EXCL), name, &fuse.CreateOut{})
	}},
	{"symlink", func(wfs *WFS, name string) fuse.Status {
		return wfs.Symlink(make(chan struct{}), &fuse.InHeader{NodeId: 1}, "target", name, &fuse.EntryOut{})
	}},
}

// ownerDownMount is a mount whose mutation stream answers creates with fail,
// rendered as the filer's stream handler renders an error, after storing the
// entry when ownerStored is set. The unary call reaches the same filer.
func ownerDownMount(t *testing.T, fail error, ownerStored bool) (*WFS, *exclusiveCreateFiler, *atomic.Int32) {
	t.Helper()
	fake := newExclusiveCreateFiler()
	wfs := peerMount(t, fake)
	wfs.filerCallTimeout = 200 * time.Millisecond
	startFakeFiler(t, wfs, fake)
	streamed := new(atomic.Int32)
	wfs.streamMutate = answeringMux(t, wfs, func(req *filer_pb.StreamMutateEntryRequest) *filer_pb.StreamMutateEntryResponse {
		streamed.Add(1)
		if ownerStored {
			if resp, err := fake.CreateEntry(context.Background(), req.GetCreateRequest()); err != nil || resp.GetError() != "" {
				t.Errorf("the owner's create: %v %v", resp, err)
			}
		}
		return &filer_pb.StreamMutateEntryResponse{
			IsLast:   true,
			Response: &filer_pb.StreamMutateEntryResponse_CreateResponse{CreateResponse: &filer_pb.CreateEntryResponse{Error: fail.Error()}},
			Error:    fail.Error(),
			Errno:    int32(syscall.EIO),
		}
	})
	return wfs, fake, streamed
}

// The filer could not pass the create on to the entry's write owner. That
// lasts until the lock ring names another owner, so the create goes out again
// over the unary call, whose retries wait for it, and does not fail the caller.
func TestCreateIsSentAgainWhenItsWriteOwnerIsDown(t *testing.T) {
	for _, down := range []error{
		status.Error(codes.Unavailable, `connection error: desc = "transport: Error while dialing: dial tcp 127.0.0.1:18888: connect: connection refused"`),
		status.Error(codes.Canceled, "grpc: the client connection is closing"),
	} {
		for _, tc := range createKinds {
			t.Run(tc.name+" "+status.Code(down).String(), func(t *testing.T) {
				wfs, fake, streamed := ownerDownMount(t, down, false)
				if st := tc.call(wfs, "out"); st != fuse.OK {
					t.Fatalf("%s = %v, want OK", tc.name, st)
				}
				if streamed.Load() != 1 || fake.stored("/out") == nil {
					t.Fatalf("sent %d times on the stream, stored %v", streamed.Load(), fake.stored("/out"))
				}
			})
		}
	}
}

// The write owner stored the create and went away before it answered: the
// second send is refused over the create's own entry, which is no EEXIST.
func TestCreateItsWriteOwnerStoredBeforeItWentDownSucceeds(t *testing.T) {
	gone := status.Error(codes.Unavailable, "error reading from server: EOF")
	for _, tc := range createKinds {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fake, _ := ownerDownMount(t, gone, true)
			if st := tc.call(wfs, "out"); st != fuse.OK {
				t.Fatalf("%s = %v, want OK: the entry is its own", tc.name, st)
			}
			if entry, _, st := wfs.maybeLoadEntry(context.Background(), util.FullPath("/out")); st != fuse.OK || entry.GetAttributes().GetInode() != fake.stored("/out").GetAttributes().GetInode() {
				t.Fatalf("the mount's view of /out: %v %v", entry, st)
			}
		})
	}
}

// A refusal over the stream is the filer's answer and stays final, also when
// its message names a path with a word that a connection failure has.
func TestCreateRefusedOnTheStreamIsNotSentAgain(t *testing.T) {
	for _, tc := range createKinds {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fake, streamed := ownerDownMount(t, status.Error(codes.PermissionDenied, "not for this mount: /transport/out"), false)
			if st := tc.call(wfs, "out"); st == fuse.OK {
				t.Fatalf("%s succeeded", tc.name)
			}
			if streamed.Load() != 1 || fake.stored("/out") != nil {
				t.Fatalf("sent %d times on the stream, stored %v", streamed.Load(), fake.stored("/out"))
			}
		})
	}
}
