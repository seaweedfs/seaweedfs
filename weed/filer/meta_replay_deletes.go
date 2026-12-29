package filer

import (
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	replayedDeletesLimit      = 1 << 18
	replayedDeletesPruneEvery = 10 * time.Second
	// An event can be delivered at a later position than its commit stamp.
	replayedDeletesSlack = time.Minute
)

// replayedDeletes holds the commit stamps of the deletes that peers sent, as a
// deleted path has no entry to keep one. The logs of the peers are read side by
// side, so the create of a path can come after its delete.
type replayedDeletes struct {
	mu       sync.Mutex
	files    map[util.FullPath]int64
	dirs     map[util.FullPath]int64 // covers the paths below too
	prunedAt time.Time
}

// add records a delete. Those up to lowTsNs, which every peer has delivered,
// are no longer needed. At the limit a delete is not recorded.
func (d *replayedDeletes) add(path util.FullPath, isDir bool, tsNs, lowTsNs int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.files == nil {
		d.files, d.dirs = make(map[util.FullPath]int64), make(map[util.FullPath]int64)
	}
	if now := time.Now(); now.Sub(d.prunedAt) >= replayedDeletesPruneEvery {
		d.prunedAt = now
		for _, m := range []map[util.FullPath]int64{d.files, d.dirs} {
			for p, deletedTsNs := range m {
				if deletedTsNs <= lowTsNs-int64(replayedDeletesSlack) {
					delete(m, p)
				}
			}
		}
	}
	m := d.files
	if isDir {
		m = d.dirs
	}
	if cur, found := m[path]; found || len(d.files)+len(d.dirs) < replayedDeletesLimit {
		m[path] = max(cur, tsNs)
	}
}

// after reports whether path, or a directory above it, was deleted after tsNs.
func (d *replayedDeletes) after(path util.FullPath, tsNs int64) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.files[path] > tsNs || d.dirs[path] > tsNs {
		return true
	}
	if len(d.dirs) == 0 {
		return false
	}
	for i := strings.LastIndexByte(string(path), '/'); i > 0; i = strings.LastIndexByte(string(path[:i]), '/') {
		if d.dirs[path[:i]] > tsNs {
			return true
		}
	}
	return false
}
