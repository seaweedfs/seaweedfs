package mount

import "github.com/seaweedfs/go-fuse/v2/fuse"

// WinFsp has no FUSE kernel that caches attribute replies.
func serverTakesLateAttrReply(*fuse.Server) bool {
	return false
}

// WinFsp passes no ACLs on.
func serverIgnoresACLs(*fuse.Server) bool {
	return true
}
