package filer

import (
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// maxTruncateManifestDepth bounds how far manifests in manifests are opened.
const maxTruncateManifestDepth = 4

// TruncateChunks returns chunks as they are once the file is cut to size:
// manifests the cut goes through are replaced by the chunks they hold
// (ExpandManifestsAt), chunks past size are dropped and a chunk the cut goes
// through is replaced by a shortened copy, as the mount's setattr does.
// Without this, a file shrunk by its size alone keeps the cut bytes: reads
// that go by the chunks still serve them, and they return as data when the
// file grows again. resolve reads the chunks one manifest holds; like the
// chunks given, they keep their sizes.
func TruncateChunks(chunks []*filer_pb.FileChunk, size int64, resolve func(manifest *filer_pb.FileChunk) ([]*filer_pb.FileChunk, error)) ([]*filer_pb.FileChunk, error) {
	cut, _, err := ExpandManifestsAt(chunks, size, resolve)
	if err != nil {
		return nil, err
	}
	return CutChunksAt(cut, size), nil
}

// CutChunksAt drops the chunks that start at or past size and replaces a chunk
// that runs past it by a shortened copy, leaving the one given at its size: a
// mount handle shares its entry's chunks with its ChunkGroup, where an upload
// attaching its chunk reads them under the group's locks, not the entry's.
// Manifests the cut goes through must have been expanded first.
func CutChunksAt(chunks []*filer_pb.FileChunk, size int64) []*filer_pb.FileChunk {
	var kept []*filer_pb.FileChunk
	for _, chunk := range chunks {
		if chunkEnd(chunk) > size {
			if chunk.Offset >= size {
				continue
			}
			chunk = proto.Clone(chunk).(*filer_pb.FileChunk)
			chunk.Size = uint64(size - chunk.Offset)
		}
		kept = append(kept, chunk)
	}
	return kept
}

// ResetResizedDigest replaces the stored digests of an entry whose size was
// just changed without writing its bytes. A cut chunk keeps the digest of its
// whole needle, and one followed by a hole that of its own bytes, so an ETag
// derived from the chunks (ETagChunks) would still be the MD5 of the content
// before. The entry gets an S3 ETag of its own instead, in the multipart form
// that clients do not take for an MD5; the next write drops it. Call it once
// the new chunks, size and mtime are set: the mtime tells apart contents whose
// pending writes are not in the chunks yet.
func ResetResizedDigest(entry *filer_pb.Entry) {
	entry.ClearContentDigest()
	if _, ok := ETagOfInlineContent(entry); ok {
		return
	}
	h := util.NewMd5()
	fmt.Fprintf(h, "%d,%d,%d;", FileSize(entry), entry.Attributes.Mtime, entry.Attributes.MtimeNs)
	for _, chunk := range entry.GetChunks() {
		fmt.Fprintf(h, "%s,%d,%d;", chunk.ETag, chunk.Offset, chunk.Size)
	}
	if entry.Extended == nil {
		entry.Extended = make(map[string][]byte)
	}
	entry.Extended[s3_constants.ExtETagKey] = fmt.Appendf(nil, "%x-%d", h.Sum(nil), max(1, int64(len(entry.GetChunks()))))
}

// ExpandManifestsAt returns chunks with every manifest that a cut at size goes
// through replaced by the chunks it holds, nested ones too. Cutting a manifest
// only shortens its span: reads resolve its chunks at their own sizes, so what
// lay past the cut would come back as data once the file grows over it again
// without writing it (a hole, an extending truncate). The chunks are cut
// instead. A manifest's chunks are first cut to its own span, since one
// shortened before this was in place still holds them whole. Manifests that
// lie wholly before or after the cut are left as they are. expanded reports
// whether a manifest was replaced.
func ExpandManifestsAt(chunks []*filer_pb.FileChunk, size int64, resolve func(*filer_pb.FileChunk) ([]*filer_pb.FileChunk, error)) (cut []*filer_pb.FileChunk, expanded bool, err error) {
	for i, chunk := range chunks {
		if !CutGoesThrough(chunk, size) {
			if cut != nil {
				cut = append(cut, chunk)
			}
			continue
		}
		if cut == nil {
			cut = append(make([]*filer_pb.FileChunk, 0, len(chunks)), chunks[:i]...)
		}
		held, err := expandManifestAt(chunk, size, resolve, 1)
		if err != nil {
			return nil, false, err
		}
		cut = append(cut, held...)
	}
	if cut == nil {
		return chunks, false, nil
	}
	return cut, true, nil
}

// ExpandManifestAt returns the chunks manifest holds, cut to its span, with
// nested manifests a cut at size goes through opened too; a size of -1 opens
// none of them.
func ExpandManifestAt(manifest *filer_pb.FileChunk, size int64, resolve func(*filer_pb.FileChunk) ([]*filer_pb.FileChunk, error)) ([]*filer_pb.FileChunk, error) {
	return expandManifestAt(manifest, size, resolve, 1)
}

func expandManifestAt(manifest *filer_pb.FileChunk, size int64, resolve func(*filer_pb.FileChunk) ([]*filer_pb.FileChunk, error), depth int) ([]*filer_pb.FileChunk, error) {
	if depth > maxTruncateManifestDepth {
		return nil, fmt.Errorf("manifest %s: nested deeper than %d", manifest.GetFileIdString(), maxTruncateManifestDepth)
	}
	held, err := resolve(manifest)
	if err != nil {
		return nil, fmt.Errorf("manifest %s: %w", manifest.GetFileIdString(), err)
	}
	end := chunkEnd(manifest)
	var chunks []*filer_pb.FileChunk
	for _, chunk := range held {
		if chunk.Offset >= end {
			continue
		}
		if chunkEnd(chunk) > end {
			chunk = proto.Clone(chunk).(*filer_pb.FileChunk)
			chunk.Size = uint64(end - chunk.Offset)
		}
		if CutGoesThrough(chunk, size) {
			nested, err := expandManifestAt(chunk, size, resolve, depth+1)
			if err != nil {
				return nil, err
			}
			chunks = append(chunks, nested...)
			continue
		}
		chunks = append(chunks, chunk)
	}
	return chunks, nil
}

// CutGoesThrough reports whether chunk is a manifest a cut at size divides.
func CutGoesThrough(chunk *filer_pb.FileChunk, size int64) bool {
	return chunk.IsChunkManifest && chunk.Offset < size && chunkEnd(chunk) > size
}
