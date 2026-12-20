package filer_pb

import (
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// recursiveListingNeverReason is the ErrorInfo reason a filer attaches to the
// Unimplemented answer of ListEntriesRecursive when its store configuration
// can list no directory recursively, so no call can succeed while that filer
// runs. An older filer, or a decline for one subtree only (a remote mount),
// answers Unimplemented without it.
const recursiveListingNeverReason = "RECURSIVE_LISTING_NEVER"

// RecursiveListingNeverError is the Unimplemented status carrying that reason.
func RecursiveListingNeverError(msg string) error {
	st := status.New(codes.Unimplemented, msg)
	if withReason, err := st.WithDetails(&errdetails.ErrorInfo{Reason: recursiveListingNeverReason, Domain: "seaweedfs"}); err == nil {
		return withReason.Err()
	}
	return st.Err()
}

// IsRecursiveListingNever reports whether err is a filer's answer that its
// store can list nothing recursively.
func IsRecursiveListingNever(err error) bool {
	st, ok := util.ServerStatus(err)
	if !ok || st.Code() != codes.Unimplemented {
		return false
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetReason() == recursiveListingNeverReason {
			return true
		}
	}
	return false
}
