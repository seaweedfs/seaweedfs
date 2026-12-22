package topology

import (
	"fmt"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/storage/types"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type Collection struct {
	Name                     string
	volumeSizeLimit          uint64
	replicationAsMin         bool
	maxWritableVolumes       int
	writableChanges          *writableChanges
	storageType2VolumeLayout *util.ConcurrentReadMap
	growth                   growthFence
	dropLock                 sync.RWMutex
	dropped                  bool // layouts created from now on refuse registrations
}

func NewCollection(name string, volumeSizeLimit uint64, replicationAsMin bool) *Collection {
	c := &Collection{
		Name:             name,
		volumeSizeLimit:  volumeSizeLimit,
		replicationAsMin: replicationAsMin,
	}
	c.storageType2VolumeLayout = util.NewConcurrentReadMap()
	return c
}

func (c *Collection) String() string {
	return fmt.Sprintf("Name:%s, volumeSizeLimit:%d, storageType2VolumeLayout:%v", c.Name, c.volumeSizeLimit, c.storageType2VolumeLayout)
}

func (c *Collection) GetOrCreateVolumeLayout(rp *super_block.ReplicaPlacement, ttl *needle.TTL, diskType types.DiskType) *VolumeLayout {
	keyString := rp.String()
	if ttl != nil {
		keyString += ttl.String()
	}
	if diskType != types.HardDriveType {
		keyString += string(diskType)
	}
	if vl, found := c.storageType2VolumeLayout.Find(keyString); found {
		return vl.(*VolumeLayout)
	}
	c.dropLock.RLock()
	defer c.dropLock.RUnlock()
	vl := c.storageType2VolumeLayout.Get(keyString, func() interface{} {
		layout := NewVolumeLayout(rp, ttl, diskType, c.volumeSizeLimit, c.replicationAsMin)
		layout.dropped = c.dropped
		layout.maxWritableVolumes = c.maxWritableVolumes
		layout.writableChanges = c.writableChanges
		return layout
	})
	return vl.(*VolumeLayout)
}

func (c *Collection) GetVolumeLayout(rp *super_block.ReplicaPlacement, ttl *needle.TTL, diskType types.DiskType) (*VolumeLayout, bool) {
	keyString := rp.String()
	if ttl != nil {
		keyString += ttl.String()
	}
	if diskType != types.HardDriveType {
		keyString += string(diskType)
	}
	vl, ok := c.storageType2VolumeLayout.Find(keyString)
	if !ok {
		return nil, false
	}
	return vl.(*VolumeLayout), true
}

func (c *Collection) hasLayout(vl *VolumeLayout) bool {
	for _, l := range c.storageType2VolumeLayout.Items() {
		if l == vl {
			return true
		}
	}
	return false
}

func (c *Collection) GetAllVolumeLayouts() []*VolumeLayout {
	var vls []*VolumeLayout
	for _, vl := range c.storageType2VolumeLayout.Items() {
		if vl != nil {
			vls = append(vls, vl.(*VolumeLayout))
		}
	}
	return vls
}

func (c *Collection) drop() {
	c.dropLock.Lock()
	defer c.dropLock.Unlock()
	c.dropped = true
}

// dropIfEmpty drops a collection without layouts, and reports whether this call
// did.
func (c *Collection) dropIfEmpty() bool {
	c.dropLock.Lock()
	defer c.dropLock.Unlock()

	if c.dropped || len(c.storageType2VolumeLayout.Items()) > 0 {
		return false
	}
	c.dropped = true
	return true
}

// DeleteVolumeLayout deletes the layout unless a volume is registered in it.
func (c *Collection) DeleteVolumeLayout(rp *super_block.ReplicaPlacement, ttl *needle.TTL, diskType types.DiskType) {
	keyString := rp.String()
	if ttl != nil {
		keyString += ttl.String()
	}
	if diskType != types.HardDriveType {
		keyString += string(diskType)
	}
	// A racing registration retries until it resolves into a fresh layout.
	if vl, found := c.storageType2VolumeLayout.Find(keyString); found && vl.(*VolumeLayout).dropIfEmpty() {
		c.storageType2VolumeLayout.Delete(keyString)
	}
}

func (c *Collection) Lookup(vid needle.VolumeId) []*DataNode {
	for _, vl := range c.storageType2VolumeLayout.Items() {
		if vl != nil {
			if list := vl.(*VolumeLayout).Lookup(vid); list != nil {
				return list
			}
		}
	}
	return nil
}

func (c *Collection) ListVolumeServers() (nodes []*DataNode) {
	for _, vl := range c.storageType2VolumeLayout.Items() {
		if vl != nil {
			if list := vl.(*VolumeLayout).ListVolumeServers(); list != nil {
				nodes = append(nodes, list...)
			}
		}
	}
	return
}
