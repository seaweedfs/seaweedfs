package chunkstore

import (
	"flag"

	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// DefaultChunkPath is the filer directory shared by master creation and
// blockvolume attachment. Both commands register the same storage flags.
const DefaultChunkPath = "/swblock/chunks"

func RegisterSWFSFlags(fs *flag.FlagSet, filer, path, collection, replication *string, tls *link.TLSFiles) {
	fs.StringVar(filer, "chunk-filer", "", "SeaweedFS filer gRPC address host:port")
	fs.StringVar(path, "chunk-path", DefaultChunkPath, "filer directory holding one directory per volume")
	fs.StringVar(collection, "chunk-collection", "", "collection for chunk needles (empty = filer default / storage rule)")
	fs.StringVar(replication, "chunk-replication", "", "replication for chunk needles (empty = filer default / storage rule)")
	fs.StringVar(&tls.Cert, "chunk-tls-cert", "", "certificate (PEM) presented to the SeaweedFS filer and masters when their gRPC has TLS on (security.toml [grpc]); with --chunk-tls-key and --chunk-ca")
	fs.StringVar(&tls.Key, "chunk-tls-key", "", "the key of --chunk-tls-cert (PEM)")
	fs.StringVar(&tls.CA, "chunk-ca", "", "CA (PEM) the SeaweedFS servers' certificates must verify against (security.toml [grpc] ca)")
}
