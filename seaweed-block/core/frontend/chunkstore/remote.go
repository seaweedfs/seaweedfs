package chunkstore

import (
	"context"
	"errors"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
)

// Filer is the metadata side chunkstore needs from a SeaweedFS filer: one
// entry per volume HEAD (and per snapshot), written with a precondition.
//
// The two SeaweedFS failure styles are normalised here:
//   - CreateEntry reports a failed o_excl / condition in the response's
//     ErrorCode with a nil gRPC error;
//   - UpdateEntry reports a failed expected_extended as gRPC FailedPrecondition.
//
// Both become ErrExists / ErrPrecondition so callers branch on one thing.
type Filer interface {
	// LookupEntry returns ErrNotFound when dir/name does not exist.
	LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error)
	// CreateEntry with oExcl returns ErrExists when dir/name already exists.
	CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error
	// UpdateEntry applies e only if every expected extended key still holds
	// the given value; otherwise ErrPrecondition. ErrNotFound if absent.
	UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error
	// ListEntries returns up to limit (0 = the filer's default) children of
	// dir whose names start with prefix and sort after startAfter, in name
	// order. A directory that does not exist lists as empty.
	ListEntries(ctx context.Context, dir, prefix, startAfter string, limit uint32) ([]*filerpb.Entry, error)
	// DeleteEntry removes dir/name and lets the filer reclaim its data, only if
	// every expected extended key still holds the given value; otherwise
	// ErrPrecondition (also when the entry is missing and expected is not
	// empty). An unconditional delete of a missing entry succeeds.
	DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error
}

// ChunkConditionFiler is a Filer that can also send the filer's
// IF_CHUNKS_EQUAL write condition: UpdateEntryIfChunks applies e only if every
// expected extended key still holds its value AND the stored entry's chunk
// fids still equal fids as a multiset; otherwise ErrPrecondition. A filer
// that predates the condition drops it and applies the write unguarded, which
// only a probe can tell (BCatalog.checkConditionalHead); a wrapper that does
// not forward this method is treated the same way.
type ChunkConditionFiler interface {
	UpdateEntryIfChunks(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte, fids []string) error
}

// chunksEqual is the filer write condition that the stored chunk fids equal
// fids as a multiset (no fids: the entry has no chunks).
func chunksEqual(fids []string) *filerpb.WriteCondition {
	return &filerpb.WriteCondition{Clauses: []*filerpb.WriteCondition_Clause{{Kind: filerpb.WriteCondition_IF_CHUNKS_EQUAL, Fids: fids}}}
}

// entryFids is the multiset of e's chunk fids, in its order.
func entryFids(e *filerpb.Entry) []string {
	fids := make([]string, 0, len(e.GetChunks()))
	for _, c := range e.GetChunks() {
		fids = append(fids, c.GetFileId())
	}
	return fids
}

// fidsEqual compares two fid lists as multisets, as the filer does.
func fidsEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	n := make(map[string]int, len(a))
	for _, f := range a {
		n[f]++
	}
	for _, f := range b {
		if n[f]--; n[f] < 0 {
			return false
		}
	}
	return true
}

// Blobs stores immutable chunk payloads as SeaweedFS needles.
type Blobs interface {
	// Put stores data as a new needle and returns its fid. A fid is never
	// reused, so a Put can never overwrite data another manifest references.
	Put(ctx context.Context, data []byte) (fid string, err error)
	// Get returns the whole needle payload. When the store reports the
	// needle absent (not merely unreachable), the error wraps
	// ErrBlobNotFound.
	Get(ctx context.Context, fid string) ([]byte, error)
}

var (
	// ErrNotFound: the filer entry does not exist.
	ErrNotFound = errors.New("chunkstore: entry not found")
	// ErrExists: an exclusive create found the entry already there.
	ErrExists = errors.New("chunkstore: entry already exists")
	// ErrPrecondition: a conditional write lost (HEAD changed under us).
	ErrPrecondition = errors.New("chunkstore: precondition failed")
	// ErrInvalidKey: a chunk key is malformed, or names an owner that is
	// not a plain volume id, or is qualified where only own keys are allowed.
	ErrInvalidKey = errors.New("chunkstore: invalid chunk key")
	// ErrBlobNotFound: the blob store answered that the needle does not
	// exist (SWFS: HTTP 404 from every location). A timeout, a refused
	// connection or any other status is not this error.
	ErrBlobNotFound = errors.New("chunkstore: needle not found")
)
