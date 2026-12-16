package s3api

import (
	"context"
	"io"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/mount_write"
)

// Cut at replacement boundaries as well as the normal upload chunk size.
// Keep offsets relative to the encrypted POST stream until IVs are derived.
// Return all successfully uploaded chunks for cleanup on a partial failure.
func (p *putStages) uploadRanges(ctx context.Context, stream io.Reader, opt *operation.ChunkedUploadOption, ranges mount_write.Ranges) (*operation.ChunkedUploadResult, error) {
	if len(ranges) == 0 {
		return p.upload(ctx, stream, opt)
	}
	result := new(operation.ChunkedUploadResult)
	for i, r := range ranges {
		length := r.End - r.Start
		part := io.LimitReader(stream, length)
		if i+1 == len(ranges) {
			// Only the last range must reach the underlying EOF. Check for
			// excess bytes and propagate any final checksum error.
			part = &decodedLengthLimiter{reader: io.NopCloser(stream), remaining: length}
		}
		options := *opt // upload wraps AssignFunc
		uploaded, err := p.upload(ctx, part, &options)
		if uploaded != nil {
			for _, c := range uploaded.FileChunks {
				c.Offset += result.TotalSize
			}
			result.FileChunks = append(result.FileChunks, uploaded.FileChunks...)
			result.TotalSize += uploaded.TotalSize
		}
		if err == nil && (uploaded == nil || uploaded.TotalSize != length) {
			err = operation.ErrTruncatedBody
		}
		if err != nil {
			// An earlier range may have completed, but metadata cannot start.
			p.uploaded = time.Time{}
			return result, err
		}
	}
	return result, nil
}

// Rebase only fresh chunks. The base entry is the immutable CAS operand,
// and fresh remains the complete (and exclusive) set of cleanup candidates.
func spliceMountChunks(base, fresh []*filer_pb.FileChunk, ranges mount_write.Ranges) ([]*filer_pb.FileChunk, bool) {
	merged := make([]*filer_pb.FileChunk, 0, len(base)+len(fresh))
	var packed int64
	for _, r := range ranges {
		for len(base) > 0 && base[0].Offset < r.Start {
			merged = append(merged, base[0])
			base = base[1:]
		}
		for len(base) > 0 && base[0].Offset < r.End {
			base = base[1:]
		}
		for pos := r.Start; pos < r.End; {
			if len(fresh) == 0 {
				return nil, false
			}
			c := fresh[0]
			if c == nil || c.IsChunkManifest || (c.Fid == nil && c.FileId == "") ||
				c.Offset != packed || c.Size == 0 || c.Size > uint64(r.End-pos) ||
				c.SseType != filer_pb.SSEType_SSE_S3 || len(c.SseMetadata) == 0 {
				return nil, false
			}
			c.Offset = pos
			pos += int64(c.Size)
			packed += int64(c.Size)
			merged = append(merged, c)
			fresh = fresh[1:]
		}
	}
	return append(merged, base...), len(fresh) == 0
}
