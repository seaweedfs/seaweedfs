//go:build !windows

package mount

import "github.com/seaweedfs/go-fuse/v2/fuse"

// serverTakesLateAttrReply is kernelTakesLateAttrReply of the version the
// kernel spoke at INIT.
func serverTakesLateAttrReply(server *fuse.Server) bool {
	return kernelTakesLateAttrReply(server.KernelSettings().Minor)
}
