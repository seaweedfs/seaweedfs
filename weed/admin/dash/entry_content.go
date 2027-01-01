package dash

import (
	"context"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// ReadEntryContent reads the entry into memory, up to limit bytes, and reports
// whether it has more. Nothing else in the admin reads a whole file to memory:
// a size that was looked up before may no longer be that of the file.
func (s *AdminServer) ReadEntryContent(ctx context.Context, entry *filer_pb.Entry, limit int64) (content []byte, more bool, err error) {
	if len(entry.Content) > 0 && len(entry.GetChunks()) == 0 {
		if int64(len(entry.Content)) > limit {
			return entry.Content[:limit], true, nil
		}
		return entry.Content, false, nil
	}
	size := filer.FileSize(entry)
	if size == 0 {
		return nil, false, nil
	}
	w := &sliceWriter{dst: make([]byte, min(size, uint64(limit)))}
	streamFn, err := filer.PrepareStreamContentWithThrottler(ctx, s.GetMasterClient(), VolumeServerReadJwt, entry.GetChunks(), 0, int64(len(w.dst)), 0)
	if err != nil {
		return nil, false, err
	}
	if err := streamFn(w); err != nil {
		return nil, false, err
	}
	return w.dst[:w.n], size > uint64(limit), nil
}
