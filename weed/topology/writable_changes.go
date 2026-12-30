package topology

import (
	"slices"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// writableChanges holds the volumes that left or rejoined a writable list,
// with the servers holding them, until the master tells its clients. A volume
// that left and rejoined since is told as both, so clients still drop what
// they drew on it.
type writableChanges struct {
	mu         sync.Mutex
	unwritable map[needle.VolumeId][]*DataNode
	writable   map[needle.VolumeId][]*DataNode
	ready      chan struct{}
}

func newWritableChanges() *writableChanges {
	return &writableChanges{
		unwritable: make(map[needle.VolumeId][]*DataNode),
		writable:   make(map[needle.VolumeId][]*DataNode),
		ready:      make(chan struct{}, 1),
	}
}

func (w *writableChanges) note(vid needle.VolumeId, writable bool, nodes []*DataNode) {
	if w == nil || len(nodes) == 0 {
		return
	}
	w.mu.Lock()
	if writable {
		w.writable[vid] = nodes
	} else {
		w.unwritable[vid] = nodes
		delete(w.writable, vid)
	}
	w.mu.Unlock()
	select {
	case w.ready <- struct{}{}:
	default:
	}
}

// noteWritable records that vid left or joined the writable list. Callers hold
// accessLock.
func (vl *VolumeLayout) noteWritable(vid needle.VolumeId, writable bool) {
	if vl.writableChanges == nil {
		return
	}
	if location := vl.vid2location[vid]; location != nil {
		vl.writableChanges.note(vid, writable, slices.Clone(location.list))
	}
}

// noteStalled has clients drop what they drew on vid, which stays writable.
func (vl *VolumeLayout) noteStalled(vid needle.VolumeId) {
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	vl.noteWritable(vid, false)
}

// heldOffWritable lists the volumes every layout holding them keeps off its
// writable list although all their copies are known, and those on a stalled
// disk, so a client that missed a push while disconnected learns it on
// reconnect. A volume still missing copies, as right after a leader change, is
// left out.
func (t *Topology) heldOffWritable() map[needle.VolumeId]struct{} {
	held := make(map[needle.VolumeId]struct{})
	writable := make(map[needle.VolumeId]struct{})
	for _, c := range t.collectionMap.Items() {
		for _, vl := range c.(*Collection).GetAllVolumeLayouts() {
			vl.accessLock.RLock()
			for vid := range vl.vid2location {
				if _, ok := vl.writableMembers[vid]; ok && !vl.onStalledDisk(vid) {
					writable[vid] = struct{}{}
				} else if ok || vl.enoughCopies(vid) {
					held[vid] = struct{}{}
				}
			}
			vl.accessLock.RUnlock()
		}
	}
	for vid := range writable {
		delete(held, vid)
	}
	return held
}

// WritableChanged is ready once a volume left or rejoined a writable list.
func (t *Topology) WritableChanged() <-chan struct{} {
	if t.writableChanges == nil {
		return nil
	}
	return t.writableChanges.ready
}

// TakeWritableChanges returns, per server, the volumes that left a writable
// list and those that rejoined one since the last call.
func (t *Topology) TakeWritableChanges() []*master_pb.VolumeLocation {
	w := t.writableChanges
	if w == nil {
		return nil
	}
	w.mu.Lock()
	unwritable, writable := w.unwritable, w.writable
	w.unwritable = make(map[needle.VolumeId][]*DataNode)
	w.writable = make(map[needle.VolumeId][]*DataNode)
	w.mu.Unlock()

	byNode := make(map[*DataNode]*master_pb.VolumeLocation)
	var locations []*master_pb.VolumeLocation
	locationOf := func(dn *DataNode) *master_pb.VolumeLocation {
		location := byNode[dn]
		if location == nil {
			location = dn.ToVolumeLocation()
			byNode[dn] = location
			locations = append(locations, location)
		}
		return location
	}
	for vid, nodes := range unwritable {
		for _, dn := range nodes {
			location := locationOf(dn)
			location.UnwritableVids = append(location.UnwritableVids, uint32(vid))
		}
	}
	for vid, nodes := range writable {
		for _, dn := range nodes {
			location := locationOf(dn)
			location.WritableVids = append(location.WritableVids, uint32(vid))
		}
	}
	return locations
}
