package main

import (
	"net"

	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/host/master"
)

// serveISCSIPortal answers iSCSI logins on listen until its listener is closed.
func serveISCSIPortal(h *master.Host, listen string) (net.Listener, error) {
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, err
	}
	go (&iscsi.Portal{Locate: h.ISCSITarget}).Serve(ln)
	return ln, nil
}
