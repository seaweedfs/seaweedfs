//go:build !windows

package mount

import "github.com/seaweedfs/go-fuse/v2/fuse"

// serverTakesLateAttrReply is kernelTakesLateAttrReply of the version the
// kernel spoke at INIT.
func serverTakesLateAttrReply(server *fuse.Server) bool {
	return kernelTakesLateAttrReply(server.KernelSettings().Minor)
}

// serverIgnoresACLs reports whether the kernel passes ACLs on without a check of
// who sets them, and does not go by them, as Linux before 4.9 does.
func serverIgnoresACLs(server *fuse.Server) bool {
	return server.KernelSettings().Flags64()&fuse.CAP_POSIX_ACL == 0
}
