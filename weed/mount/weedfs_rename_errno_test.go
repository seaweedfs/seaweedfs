package mount

import (
	"fmt"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A failed rename is ENOENT only for a missing entry, whose text survives the
// trip over gRPC. A store error that says "not found" on its own, as TiKV's
// region misses do, is EIO, also when the filer put it under "not found".
func TestRenameRefusalNotFound(t *testing.T) {
	missing := fmt.Sprintf("/d/a not found: %v", filer_pb.ErrNotFound)
	regionMiss := `region not found for key "d/a"`
	request := &filer_pb.StreamRenameEntryRequest{OldDirectory: "/d", OldName: "a", NewDirectory: "/d", NewName: "b"}
	cases := []struct {
		name string
		err  error
		want fuse.Status
	}{
		{"missing", &streamMutateError{msg: missing, errno: syscall.ENOENT}, fuse.Status(syscall.ENOENT)},
		{"missing, unary", fmt.Errorf("dir Rename /d/a => /d/b receive: %v", status.Error(codes.Unknown, missing)), fuse.Status(syscall.ENOENT)},
		{"missing sentinel", fmt.Errorf("rename: %w", filer_pb.ErrNotFound), fuse.Status(syscall.ENOENT)},
		{"store error", &streamMutateError{msg: "look up /d/a: " + regionMiss, errno: syscall.EIO}, fuse.EIO},
		{"store error, unary", fmt.Errorf("dir Rename /d/a => /d/b receive: %v", status.Error(codes.Unknown, "look up /d/a: "+regionMiss)), fuse.EIO},
		{"store error labelled not found", &streamMutateError{msg: "/d/a not found: " + regionMiss, errno: syscall.ENOENT}, fuse.EIO},
		{"not empty", &streamMutateError{msg: "/d/b is not empty", errno: syscall.ENOTEMPTY}, fuse.Status(syscall.ENOTEMPTY)},
		{"not directory", &streamMutateError{msg: "/d/b is not directory", errno: syscall.ENOTDIR}, fuse.ENOTDIR},
		{"no answer", fmt.Errorf("%w: response timed out", ErrStreamTransport), fuse.EIO},
		{"read-only target", &streamMutateError{msg: status.Error(codes.FailedPrecondition, "/d/b: "+filer_pb.ErrReadOnly.Error()).Error(), errno: syscall.EIO}, readOnlyStatus},
		{"name too long, unary", fmt.Errorf("dir Rename /d/a => /d/b receive: %v", status.Error(codes.InvalidArgument, "/d/b: "+filer_pb.ErrEntryNameTooLong.Error())), fuse.Status(syscall.ENAMETOOLONG)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := renameRefusal(tc.err, request); got != tc.want {
				t.Fatalf("renameRefusal(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
