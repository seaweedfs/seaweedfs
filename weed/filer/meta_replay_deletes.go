package filer

import (
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	replayedDeletesLimit      = 1 << 18
	replayedDeletesPruneEvery = 10 * time.Second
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

// add records a delete. No peer brings a change stamped up to throughTsNs any
// more, so the deletes up to there are dropped, and at the limit the oldest ones.
func (d *replayedDeletes) add(path util.FullPath, isDir bool, tsNs, throughTsNs int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.files == nil {
		d.files, d.dirs = make(map[util.FullPath]int64), make(map[util.FullPath]int64)
	}
	if now := time.Now(); now.Sub(d.prunedAt) >= replayedDeletesPruneEvery {
		d.prunedAt = now
		d.dropThrough(throughTsNs)
	}
	if len(d.files)+len(d.dirs) >= replayedDeletesLimit {
		stamps := slices.AppendSeq(slices.Collect(maps.Values(d.files)), maps.Values(d.dirs))
		slices.Sort(stamps)
		d.dropThrough(stamps[len(stamps)/4])
	}
	m := d.files
	if isDir {
		m = d.dirs
	}
	m[path] = max(m[path], tsNs)
}

func (d *replayedDeletes) dropThrough(tsNs int64) {
	for _, m := range []map[util.FullPath]int64{d.files, d.dirs} {
		maps.DeleteFunc(m, func(_ util.FullPath, deletedTsNs int64) bool { return deletedTsNs <= tsNs })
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
