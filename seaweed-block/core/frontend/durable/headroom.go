package durable

import (
	"errors"
	"fmt"
	"log"

	"github.com/seaweedfs/seaweed-block/core/geometry"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// rootFree probes the free bytes of the durable root's file system (nil where
// it cannot tell); tests replace it.
var rootFree = spillFree

// Operator guide, Size a host: a full local disk fails guest writes, so a
// volume is created or made larger only with room for its full size and its
// WAL, and an existing volume opens with a loud warning when its remaining
// sparse growth and the WAL no longer fit. None of them adds state.
func (p *DurableProvider) refuseCreateWithoutHeadroom(volumeID string) error {
	free := rootFree(p.cfg.StorageRoot)
	if free == nil {
		return nil
	}
	have, err := free()
	size := int64(p.cfg.NumBlocks) * int64(p.cfg.BlockSize)
	need := size + storage.DefaultWALBytes
	if geometry.LabBigVolume {
		// A lab build (swblock_lab_bigvol): scale rehearsals create sparse
		// volumes far larger than the disk. Warn, never refuse.
		if err == nil && have < need {
			log.Printf("durable: LAB BUILD: creating volume %s with %d bytes free on %s, below its size %d + WAL %d; guest writes fail when the disk fills",
				volumeID, have, p.cfg.StorageRoot, size, storage.DefaultWALBytes)
		}
		return nil
	}
	if err == nil && have < need {
		return fmt.Errorf("durable: %s has %d bytes free; volume %s needs %d (size %d + WAL %d): free space on it or use a larger file system",
			p.cfg.StorageRoot, have, volumeID, need, size, storage.DefaultWALBytes)
	}
	return nil
}

func (p *DurableProvider) warnLowHeadroom(volumeID, path string, size int64) {
	if err := p.lowHeadroom(path, size); err != nil {
		log.Printf("durable: WARNING volume %s: %v; when the disk fills, guest writes fail: free space on it", volumeID, err)
	}
}

// lowHeadroom is non-nil when the durable root has less room than a volume of
// size bytes in the store at path can still take.
func (p *DurableProvider) lowHeadroom(path string, size int64) error {
	free := rootFree(p.cfg.StorageRoot)
	if free == nil {
		return nil
	}
	have, err := free()
	// The store's allocation includes its WAL; only the rest is data.
	growth := max(size-max(allocatedBytes(path)-storage.DefaultWALBytes, 0), 0)
	if err != nil || have >= growth+storage.DefaultWALBytes {
		return nil
	}
	return fmt.Errorf("%s has %d bytes free, less than the volume's remaining growth %d + WAL %d", p.cfg.StorageRoot, have, growth, storage.DefaultWALBytes)
}

// growToConfigured makes a store that is smaller than cfg.GrowToBytes that
// large. When it cannot, the volume is served at the size it has.
func (p *DurableProvider) growToConfigured(volumeID string, ws *storage.WALStore) {
	blockSize := uint64(ws.BlockSize())
	have, want := uint64(ws.NumBlocks()), p.cfg.GrowToBytes/blockSize
	if want <= have {
		return
	}
	err := geometry.ValidateBlockGeometry(want, blockSize)
	if err == nil && p.cfg.AckNeedsReplicas {
		err = errors.New("its writes wait for its replicas, and a replica takes none above its own size")
	}
	if err == nil && !geometry.LabBigVolume { // a lab build's volumes are larger than its disk
		err = p.lowHeadroom(p.volumePath(volumeID), int64(want*blockSize))
	}
	if err == nil {
		err = ws.Grow(uint32(want))
	}
	if err != nil {
		log.Printf("durable: WARNING volume %s stays at %d blocks, not the %d it was started with: %v", volumeID, have, want, err)
		return
	}
	log.Printf("durable: volume %s is larger: %d blocks, it had %d", volumeID, want, have)
}
