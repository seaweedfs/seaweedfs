package topology

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// growthFence keeps volume growth and assigns out of a collection being
// deleted. Growth holds lock shared while it creates one volume; a delete
// raises deleting and then takes lock, so the volume in flight has registered,
// and is found by the delete, before the delete lists the collection's servers.
// deleteLock runs one delete of the collection at a time, and deleted marks a
// collection a delete removed.
type growthFence struct {
	lock       sync.RWMutex
	deleting   atomic.Int32
	deleteLock sync.Mutex
	deleted    atomic.Bool
}

// FenceGrowth stops assigns and volume growth in the collection, and returns
// once the volume growth is creating has registered. The returned func lets
// them back in, for a delete that failed and leaves the collection in place.
func (c *Collection) FenceGrowth() (unfence func()) {
	c.growth.deleting.Add(1)
	c.growth.lock.Lock()
	c.growth.lock.Unlock()
	return func() {
		c.growth.deleting.Add(-1)
	}
}

// FenceGrowth fences the collection published under the name, an empty one for
// a name with EC shards only, so no assign or grow places a volume under the
// name while a delete runs. A collection unpublished for being empty before its
// fence went up is let go, and the one published since, where growth registers
// its volumes, is fenced instead. It then waits for a delete already running on
// the collection. Once another delete removed the collection it finds nothing,
// so a delete never reaches a collection recreated under the name after that.
// finish ends the delete: deleted unpublishes the collection, otherwise growth
// is let back in.
func (t *Topology) FenceGrowth(collectionName string) (c *Collection, finish func(deleted bool), found bool) {
	var unfence func()
	for {
		c = t.getOrCreateCollection(collectionName)
		unfence = t.fence(c)
		if published, stillFound := t.FindCollection(collectionName); stillFound && published == c {
			break
		}
		unfence()
		if c.growth.deleted.Load() {
			return nil, nil, false
		}
	}
	c.growth.deleteLock.Lock()
	if published, stillFound := t.FindCollection(collectionName); !stillFound || published != c {
		c.growth.deleteLock.Unlock()
		unfence()
		return nil, nil, false
	}
	return c, func(deleted bool) {
		if deleted {
			c.growth.deleted.Store(true)
			t.deletes.Add(1)
			t.DeleteCollection(collectionName)
			// unpublished with its fence up, which no longer counts
			t.fences.Add(-1)
		} else {
			unfence()
		}
		c.growth.deleteLock.Unlock()
	}, true
}

// fence raises c's fence, counted among the topology's from before it goes up
// until after the returned func lets growth back in.
func (t *Topology) fence(c *Collection) (unfence func()) {
	t.fences.Add(1)
	letIn := c.FenceGrowth()
	return func() {
		letIn()
		t.fences.Add(-1)
	}
}

func (c *Collection) isDeleting() bool {
	return c.growth.deleting.Load() > 0
}

// MarkFencedVolumesReadOnly lists, in each location, the volumes it announces
// that belong to a collection a delete fenced as read-only. No assign places a
// write in them while the delete runs, and a client must not go on writing
// there with file ids it was handed before the fence, as the filer's assign
// pool would.
func (t *Topology) MarkFencedVolumesReadOnly(locations ...*master_pb.VolumeLocation) {
	fenced := t.fencedCollections()
	if len(fenced) == 0 {
		return
	}
	for _, location := range locations {
		readOnly := make(map[uint32]bool, len(location.ReadOnlyVids))
		for _, vid := range location.ReadOnlyVids {
			readOnly[vid] = true
		}
		for _, vid := range location.NewVids {
			if readOnly[vid] {
				continue
			}
			if inCollections(fenced, needle.VolumeId(vid)) {
				location.ReadOnlyVids = append(location.ReadOnlyVids, vid)
				location.ReadOnlyCanDeleteVids = append(location.ReadOnlyCanDeleteVids, vid)
				readOnly[vid] = true
			}
		}
	}
}

// IsVolumeFenced tells whether vid belongs to a collection a delete fenced.
func (t *Topology) IsVolumeFenced(vid needle.VolumeId) bool {
	return inCollections(t.fencedCollections(), vid)
}

func (t *Topology) fencedCollections() (fenced []*Collection) {
	if t.fences.Load() == 0 {
		return nil
	}
	for _, item := range t.collectionMap.Items() {
		if c := item.(*Collection); c.isDeleting() {
			fenced = append(fenced, c)
		}
	}
	return fenced
}

func inCollections(collections []*Collection, vid needle.VolumeId) bool {
	for _, c := range collections {
		if c.Lookup(vid) != nil {
			return true
		}
	}
	return false
}

// GrowRequestLayout returns the layout a queued grow request is for. A request
// whose assign saw a collection a delete has fenced since, or one unpublished
// with no unfenced collection under its name now, is fenced too: it gets that
// collection's own layout, nil once gone, to release its claim, and does not
// publish the name again. A request that follows the collection published in
// its place, while no delete finished since the assign, is bound to it, so
// that collection's delete fences it too. A delete that fences it during the lookup
// waits for the lookup before it unpublishes the name, and the lookup never
// waits behind a delete for the volume in flight.
func (t *Topology) GrowRequestLayout(option *VolumeGrowOption) (vl *VolumeLayout, fenced bool) {
	if c := option.collection; c != nil {
		for !c.isDeleting() {
			if c.growth.lock.TryRLock() {
				defer c.growth.lock.RUnlock()
				break
			}
			time.Sleep(time.Millisecond)
		}
		published, found := t.FindCollection(c.Name)
		if c.isDeleting() || !found || published.isDeleting() || published != c && t.deletes.Load() != option.deletesSeen {
			vl, _ = c.GetVolumeLayout(option.ReplicaPlacement, option.Ttl, option.DiskType)
			return vl, true
		}
		option.collection = published
		return published.GetOrCreateVolumeLayout(option.ReplicaPlacement, option.Ttl, option.DiskType), false
	}
	return t.GetVolumeLayout(option.Collection, option.ReplicaPlacement, option.Ttl, option.DiskType), false
}

func (c *Collection) unlockForGrowth() {
	c.growth.lock.RUnlock()
}

// lockForGrowth holds off a delete of the grow request's collection while
// growth creates one volume in it, and fails once a delete fenced it. A
// collection dropped only because its last layout emptied is followed to the
// one now published under its name, where the volume registers, only while no
// delete finished since the request resolved its collection: that delete may
// have removed the name in between.
func (t *Topology) lockForGrowth(option *VolumeGrowOption) bool {
	for followed := false; ; followed = true {
		c := option.collection
		c.growth.lock.RLock()
		if c.isDeleting() || followed && t.deletes.Load() != option.deletesSeen {
			c.growth.lock.RUnlock()
			if followed {
				t.deleteEmptyCollection(c)
			}
			return false
		}
		if published, found := t.FindCollection(c.Name); found && published == c {
			return true
		}
		c.growth.lock.RUnlock()
		if t.deletes.Load() != option.deletesSeen {
			return false
		}
		option.collection = t.getOrCreateCollection(c.Name)
	}
}

// deleteEmptyCollection keeps a collection that growth or a delete holds
// published: the volume in flight registers by name, and must land where the
// delete lists the servers, not in a new collection under the same name.
func (t *Topology) deleteEmptyCollection(c *Collection) {
	if !c.growth.lock.TryLock() {
		return
	}
	defer c.growth.lock.Unlock()
	if !c.isDeleting() && c.dropIfEmpty() {
		t.DeleteCollection(c.Name)
	}
}

func (t *Topology) getOrCreateCollection(collectionName string) *Collection {
	return t.collectionMap.Get(collectionName, func() interface{} {
		c := NewCollection(collectionName, t.volumeSizeLimit, t.replicationAsMin)
		c.maxWritableVolumes = t.maxWritableVolumes
		c.writableChanges = t.writableChanges
		return c
	}).(*Collection)
}
