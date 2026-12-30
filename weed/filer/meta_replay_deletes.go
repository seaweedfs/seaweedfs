package filer

import (
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	replayedDeletesLimit      = 1 << 18
	replayedDeletesPruneEvery = 10 * time.Second
)

type replayedDelete struct {
	tsNs int64
	peer pb.ServerAddress
}

// holdsBack reports whether a change that peer made at tsNs is left out. The log
// of one peer is in order: a rename over an entry is logged as the delete of that
// entry and then the move, which has the older stamp.
func (d replayedDelete) holdsBack(peer pb.ServerAddress, tsNs int64) bool {
	return d.tsNs > tsNs && d.peer.ToGrpcAddress() != peer.ToGrpcAddress()
}

// replayedDeletes holds the commit stamps of the deletes that peers sent, as a
// deleted path has no entry to keep one. The logs of the peers are read side by
// side, so the create of a path can come after its delete.
type replayedDeletes struct {
	mu       sync.Mutex
	files    map[util.FullPath]replayedDelete
	dirs     map[util.FullPath]replayedDelete // covers the paths below too
	prunedAt time.Time
}

// add records a delete. No peer brings a change stamped up to throughTsNs any
// more, so the deletes up to there are dropped, and at the limit the oldest ones.
func (d *replayedDeletes) add(peer pb.ServerAddress, path util.FullPath, isDir bool, tsNs, throughTsNs int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.files == nil {
		d.files, d.dirs = make(map[util.FullPath]replayedDelete), make(map[util.FullPath]replayedDelete)
	}
	if now := time.Now(); now.Sub(d.prunedAt) >= replayedDeletesPruneEvery {
		d.prunedAt = now
		d.dropThrough(throughTsNs)
	}
	if len(d.files)+len(d.dirs) >= replayedDeletesLimit {
		stamps := make([]int64, 0, len(d.files)+len(d.dirs))
		for _, m := range []map[util.FullPath]replayedDelete{d.files, d.dirs} {
			for _, deleted := range m {
				stamps = append(stamps, deleted.tsNs)
			}
		}
		slices.Sort(stamps)
		d.dropThrough(stamps[len(stamps)/4])
	}
	m := d.files
	if isDir {
		m = d.dirs
	}
	if tsNs > m[path].tsNs {
		m[path] = replayedDelete{tsNs, peer}
	}
}

func (d *replayedDeletes) dropThrough(tsNs int64) {
	for _, m := range []map[util.FullPath]replayedDelete{d.files, d.dirs} {
		maps.DeleteFunc(m, func(_ util.FullPath, deleted replayedDelete) bool { return deleted.tsNs <= tsNs })
	}
}

// after reports whether a peer other than peer deleted path, or a directory above
// it, after tsNs.
func (d *replayedDeletes) after(peer pb.ServerAddress, path util.FullPath, tsNs int64) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.files[path].holdsBack(peer, tsNs) || d.dirs[path].holdsBack(peer, tsNs) {
		return true
	}
	if len(d.dirs) == 0 {
		return false
	}
	for i := strings.LastIndexByte(string(path), '/'); i > 0; i = strings.LastIndexByte(string(path[:i]), '/') {
		if d.dirs[path[:i]].holdsBack(peer, tsNs) {
			return true
		}
	}
	return false
}
