package mount

import (
	"errors"
	"strings"
	"syscall"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// readOnlyStatus is the status the kernel gets when the filer refuses a write
// under a read-only filer.conf rule. That rule is how bucket quotas are
// enforced (s3.bucket.quota.enforce), so EDQUOT names the usual cause, where
// EIO named none. A path locked by hand reads as over quota too. A cluster out
// of space stays ENOSPC.
const readOnlyStatus = fuse.Status(syscall.EDQUOT)

func grpcErrorToFuseStatus(err error) fuse.Status {
	if err == nil {
		return fuse.OK
	}
	if errors.Is(err, filer_pb.ErrReadOnly) {
		return readOnlyStatus
	}

	// Unpack error for inspection
	if s, ok := status.FromError(err); ok {
		switch s.Code() {
		case codes.OK:
			return fuse.OK
		case codes.Canceled, codes.DeadlineExceeded:
			return fuse.Status(syscall.ETIMEDOUT)
		case codes.Unavailable:
			return fuse.Status(syscall.EAGAIN)
		case codes.ResourceExhausted:
			return fuse.Status(syscall.EAGAIN) // Or syscall.ENOSPC
		case codes.PermissionDenied:
			return fuse.Status(syscall.EACCES)
		case codes.Unauthenticated:
			return fuse.Status(syscall.EPERM)
		case codes.NotFound:
			return fuse.ENOENT
		case codes.AlreadyExists:
			return fuse.Status(syscall.EEXIST)
		case codes.InvalidArgument:
			return fuse.EINVAL
		}
	}

	// String matching for errors that don't have proper gRPC codes but are known
	errStr := err.Error()
	if strings.Contains(errStr, "transport") {
		return fuse.Status(syscall.EAGAIN)
	}
	// Add other string matches if necessary

	return fuse.EIO
}

// isStorageFullError reports whether a chunk upload failed because the cluster
// has no writable volume left (disks full and volume growth failed). The
// master's message reaches the mount as plain text inside
// AssignVolumeResponse.Error, so match on text rather than a status code.
func isStorageFullError(err error) bool {
	if err == nil {
		return false
	}
	errStr := strings.ToLower(err.Error())
	return strings.Contains(errStr, "no writable volumes") ||
		strings.Contains(errStr, "no free volumes")
}

// writeErrorToFuseStatus maps a dirty-page write/flush failure to the status
// returned to the kernel: EDQUOT when the path is read-only (a bucket over
// quota), ENOSPC when the cluster is out of space, EIO otherwise.
func writeErrorToFuseStatus(err error) fuse.Status {
	if errors.Is(err, filer_pb.ErrReadOnly) {
		return readOnlyStatus
	}
	if isStorageFullError(err) {
		return fuse.Status(syscall.ENOSPC)
	}
	return fuse.EIO
}

// entryCreateErrorToFuseStatus maps a failed mkdir, symlink or link create to
// the status returned to the kernel. The read-only verdict and a name that
// exists get their own errno. Everything else stays the EIO these calls have
// always returned.
func entryCreateErrorToFuseStatus(err error) fuse.Status {
	if errors.Is(err, filer_pb.ErrReadOnly) {
		return readOnlyStatus
	}
	if errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
		return fuse.Status(syscall.EEXIST)
	}
	return fuse.EIO
}

// isRetryableFilerError reports whether a filer RPC error looks transient
// enough to retry. It takes a conservative whitelist approach: only errors
// that clearly describe a permanent application-level failure
// (NotFound/AlreadyExists/InvalidArgument/PermissionDenied/Unauthenticated/
// FailedPrecondition) short-circuit the retry loop. Everything else —
// transport errors, Canceled/Unavailable/ResourceExhausted, or errors with no
// gRPC status — is treated as potentially transient and retried.
func isRetryableFilerError(err error) bool {
	if err == nil {
		return false
	}
	// CreateEntry reports a failed write condition in its response, not as a status.
	if errors.Is(err, filer_pb.ErrPreconditionFailed) {
		return false
	}
	// A read-only path is a verdict. It holds until the bucket is back under
	// quota, so retrying only held close() for 7 s before the same failure.
	if errors.Is(err, filer_pb.ErrReadOnly) {
		return false
	}
	if s, ok := status.FromError(err); ok {
		switch s.Code() {
		case codes.NotFound,
			codes.AlreadyExists,
			codes.InvalidArgument,
			codes.PermissionDenied,
			codes.Unauthenticated,
			codes.FailedPrecondition:
			return false
		}
	}
	return true
}
