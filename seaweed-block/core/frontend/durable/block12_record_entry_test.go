package durable

import (
	"path"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// isRecordEntry reports whether dir/name is a volume's record: HEAD of an
// unnamed volume's directory, or an entry of names/ (a named volume's).
func isRecordEntry(dir, name string) bool {
	return name == layout.HeadName || path.Base(dir) == layout.NamedRecordDir
}

// decodeRecordEntry decodes the record content b of dir as its store would:
// a named volume's record (under names/, with its birth) or an unnamed HEAD.
func decodeRecordEntry(dir string, b []byte, gen uint64, id layout.VolumeID) (layout.Head, error) {
	if path.Base(dir) == layout.NamedRecordDir {
		h, _, err := layout.DecodeNamedHead(b, gen, nil)
		return h, err
	}
	return layout.DecodeHead(b, gen, id)
}
