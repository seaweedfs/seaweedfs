package main

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/host/node"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// runHost is `sw-block host`, the one program of a server that starts its named
// volumes. Everything about it is in its set-up file.
func runHost(args []string, stderr io.Writer) int {
	if len(args) > 0 {
		fmt.Fprintf(stderr, "sw-block host: %q: it takes no arguments; its set-up is %s\n", args[0], node.SetupFile)
		return ops.VolumeStatusExitInvalid
	}
	fmt.Fprintln(stderr, "sw-block host:", node.Run(namedRecordOf))
	return 1
}

// namedRecordOf reads a named volume's record as the volume's process does, by
// its name through the catalog, and writes nothing.
func namedRecordOf(ctx context.Context, filer, base, name string) (layout.Head, error) {
	f, closeFn, err := dialChunkFiler(filer, link.TLSFiles{})
	if err != nil {
		return layout.Head{}, err
	}
	defer closeFn()
	blobs, ok := f.(chunkstore.Blobs)
	if !ok {
		return layout.Head{}, errors.New("the filer client does not reach the volume servers")
	}
	cat, err := chunkstore.NewBCatalog(f, blobs, base)
	if err != nil {
		return layout.Head{}, err
	}
	_, h, err := cat.OpenNamed(ctx, name)
	return h, err
}
