package filer_pb

import (
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ExtLockRequiredKey is the lock-required mark on an entry: its value names
// the distributed lock that every write, rename or delete of the entry must
// name, as CreateEntryRequest.lock_name with a token that holds it.
const ExtLockRequiredKey = "Seaweed-X-Lock-Required"

// CapabilityLockRequiredMark is the capability a filer reports in
// GetFilerConfigurationResponse.capabilities when it enforces the
// lock-required mark and checks lock-named writes. An older filer omits it.
const CapabilityLockRequiredMark = "lock-required-mark"

// lockUnsettledReason marks a lock-named write a filer turned down without
// applying it, because the lock had no settled primary.
const lockUnsettledReason = "LOCK_UNSETTLED"

// LockUnsettledError is an Unavailable status for a lock-named write turned
// down, unapplied, while the lock had no settled primary. Its detail tells the
// sender the write may be sent again, and keeps the channel from being taken
// for broken.
func LockUnsettledError(format string, args ...any) error {
	st := status.New(codes.Unavailable, fmt.Sprintf(format, args...))
	if withReason, err := st.WithDetails(&errdetails.ErrorInfo{Reason: lockUnsettledReason, Domain: "seaweedfs"}); err == nil {
		return withReason.Err()
	}
	return st.Err()
}

// IsLockUnsettled reports whether err is a filer's LockUnsettledError.
func IsLockUnsettled(err error) bool {
	st, ok := util.ServerStatus(err)
	if !ok || st.Code() != codes.Unavailable {
		return false
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetReason() == lockUnsettledReason {
			return true
		}
	}
	return false
}
