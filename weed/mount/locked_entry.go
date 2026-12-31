package mount

import (
	"maps"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

type LockedEntry struct {
	*filer_pb.Entry
	sync.RWMutex
	sseCheck sync.Once
	sse      filer_pb.SSEType
}

// Native reads cannot decrypt S3 objects. Check the entry once per metadata
// change so reads of ordinary files do not repeatedly scan their chunk list.
func (le *LockedEntry) sseType() filer_pb.SSEType {
	le.RLock()
	defer le.RUnlock()
	return le.sseTypeLocked()
}

func (le *LockedEntry) sseTypeLocked() filer_pb.SSEType {
	le.sseCheck.Do(func() {
		le.sse = le.Entry.SSEType()
	})
	return le.sse
}

func (le *LockedEntry) GetEntry() *filer_pb.Entry {
	le.RLock()
	defer le.RUnlock()
	return le.Entry
}

// SetEntry sets the entry of the LockedEntry
// entry should never be nil
func (le *LockedEntry) SetEntry(entry *filer_pb.Entry) {
	le.Lock()
	defer le.Unlock()
	le.Entry = entry
	le.sseCheck = sync.Once{}
}

func (le *LockedEntry) UpdateEntry(fn func(entry *filer_pb.Entry)) *filer_pb.Entry {
	le.Lock()
	defer le.Unlock()
	fn(le.Entry)
	le.sseCheck = sync.Once{}
	return le.Entry
}

// ClearContentDigest takes the entry lock: getxattr and listxattr read the
// Extended map under it while a write drops the S3 digests from it.
func (le *LockedEntry) ClearContentDigest() {
	le.Lock()
	defer le.Unlock()
	le.Entry.ClearContentDigest()
}

// filerEntry returns the entry for the filer's side, or nil without one. Uploads add
// their chunks under the lock: a reader without it can take the new length of the list
// with the old array, and crash. What they add later is not in the result, nor what
// setxattr changes in the map.
func (le *LockedEntry) filerEntry(dir string) *filer.Entry {
	le.RLock()
	defer le.RUnlock()
	if le.Entry == nil {
		return nil
	}
	entry := filer.FromPbEntry(dir, le.Entry)
	entry.Extended = maps.Clone(entry.Extended)
	return entry
}

func (le *LockedEntry) GetChunks() []*filer_pb.FileChunk {
	le.RLock()
	defer le.RUnlock()
	return le.Entry.Chunks
}

func (le *LockedEntry) AppendChunks(newChunks []*filer_pb.FileChunk) {
	le.Lock()
	defer le.Unlock()
	le.Entry.Chunks = append(le.Entry.Chunks, newChunks...)
	le.sseCheck = sync.Once{}
}
