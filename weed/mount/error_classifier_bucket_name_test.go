package mount

import (
	"fmt"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestMkdirOfATakenBucketName(t *testing.T) {
	err := fmt.Errorf("make bucket b: %w", filer_pb.ErrBucketNameTaken)
	if got := entryCreateErrorToFuseStatus(err); got != fuse.Status(syscall.EEXIST) {
		t.Errorf("status %v", got)
	}
	if isRetryableFilerError(err) {
		t.Error("retried")
	}
}
