// Package mount_write defines the incremental SSE-S3 mount POST wire format.
// The client names byte ranges, never file IDs, encryption keys or placements.
package mount_write

import (
	"bytes"
	"crypto/aes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

type Range struct{ Start, End int64 }
type Ranges []Range

func (rs Ranges) String() string {
	var b strings.Builder
	for i, r := range rs {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%d-%d", r.Start, r.End)
	}
	return b.String()
}

// Layout is an internal placement marker, not an authorization token. Only
// stamp it after verifying the Filer's assignment for every new needle.
func Layout(collection string, chunks []*filer_pb.FileChunk) []byte {
	h := sha256.New()
	fmt.Fprintf(h, "%s\x00", collection)
	for _, c := range chunks {
		// GetFileIdString memoizes the string representation. Don't mutate
		// the original proto, which is also the IF_ENTRY_EQUAL precondition.
		id := filer_pb.FileChunk{FileId: c.FileId, Fid: c.Fid}
		fmt.Fprintf(h, "%s:%d:%d\n", id.GetFileIdString(), c.Offset, c.Size)
	}
	return []byte(hex.EncodeToString(h.Sum(nil)))
}

// Eligible accepts only a complete, ordered, non-overlapping flat layout.
// In particular, never carry a per-volume expiration into a new revision.
func Eligible(e *filer_pb.Entry, collection string) bool {
	a := e.GetAttributes()
	if collection == "" || a == nil || a.TtlSec != 0 || a.FileSize == 0 || a.FileSize > s3_constants.S3MaxPartSize ||
		len(e.Content) > 0 || len(e.Chunks) == 0 || len(e.Chunks) >= filer.ManifestBatch ||
		len(e.Extended[s3_constants.MountSSES3LayoutKey]) == 0 || len(e.Extended[s3_constants.ExtETagKey]) == 0 {
		return false
	}
	var pos uint64
	for _, c := range e.Chunks {
		if c == nil || c.IsChunkManifest || c.Offset != int64(pos) || c.Size == 0 || c.Size > a.FileSize-pos ||
			c.SseType != filer_pb.SSEType_SSE_S3 || len(c.SseMetadata) == 0 || (c.FileId == "" && c.Fid == nil) {
			return false
		}
		pos += c.Size
	}
	return pos == a.FileSize && bytes.Equal(e.Extended[s3_constants.MountSSES3LayoutKey], Layout(collection, e.Chunks))
}

// Parse checks the exact packed body length and both boundaries of each
// replacement. A final range can append, including a zero-filled gap. The
// packed stream uses a fresh CTR key, so each non-final cut must be at a
// block boundary. The caller falls back to a normal upload otherwise.
func Parse(wire string, body int64, e *filer_pb.Entry) Ranges {
	if len(wire) == 0 || len(wire) > 2048 || body <= 0 || body > s3_constants.S3MaxPartSize {
		return nil
	}
	size := int64(e.Attributes.FileSize)
	boundary := func(i int) int64 {
		if i == len(e.Chunks) {
			return size
		}
		return e.Chunks[i].Offset
	}
	var rs Ranges
	var packed int64
	i := 0
	for item := range strings.SplitSeq(wire, ",") {
		a, b, _ := strings.Cut(item, "-")
		start, err := strconv.ParseInt(a, 10, 64)
		end, err2 := strconv.ParseInt(b, 10, 64)
		if err != nil || err2 != nil || start < 0 || start >= end || end > s3_constants.S3MaxPartSize ||
			start > size || packed%aes.BlockSize != 0 || len(rs) > 0 && start <= rs[len(rs)-1].End {
			return nil
		}
		for boundary(i) < start {
			i++
		}
		if boundary(i) != start {
			return nil
		}
		for boundary(i) < min(end, size) {
			i++
		}
		if boundary(i) != min(end, size) {
			return nil
		}
		packed += end - start
		rs = append(rs, Range{start, end})
	}
	if packed != body || packed >= max(size, rs[len(rs)-1].End) || rs.String() != wire {
		return nil
	}
	return rs
}

// FitsFlat bounds the metadata growth of repeated small appends. Estimate
// conservatively at the gateway's minimum upload chunk size of 1 MiB.
// Rechunk with a full upload before the Filer would need a manifest.
func (rs Ranges) FitsFlat(base []*filer_pb.FileChunk) bool {
	const mb = 1 << 20
	count, small := 0, 0
	for _, c := range base {
		count++
		if c.Size < mb {
			small++
		}
	}
	for _, r := range rs {
		n := r.End - r.Start
		count += int((n + mb - 1) / mb)
		if n%mb != 0 {
			small++
		}
	}
	return count < filer.ManifestBatch && small < filer.SmallChunkManifestBatch
}
