package storage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/storage/idx"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	. "github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// CatchUpOverlap is how far apart the clocks of two replicas may be.
const CatchUpOverlap = 30 * time.Second

// DiskToCatchUp has the volumes on a disk that are to be compared with their
// other replicas.
type DiskToCatchUp struct {
	Newest      uint64                     // when the newest record in all volumes was appended, about when the disk last took writes
	LastAppends map[needle.VolumeId]uint64 // the same for each volume to compare
	fileName    string
}

// ReplicasToCatchUp returns what is to be compared on each disk, along with what
// an earlier start left. It is to be called before the volumes take writes. A
// record from after now has a wrong time.
func (s *Store) ReplicasToCatchUp(now uint64) (disks []*DiskToCatchUp) {
	for _, location := range s.Locations {
		d := &DiskToCatchUp{LastAppends: make(map[needle.VolumeId]uint64), fileName: filepath.Join(location.Directory, "catch_up.json")}
		location.volumesLock.RLock()
		for vid, v := range location.volumes {
			if v.Version() != needle.Version3 || v.HasRemoteFile() {
				continue
			}
			last := v.LastAppendAtNs()
			if last <= now {
				d.Newest = max(d.Newest, last)
			}
			if v.NeedToReplicate() {
				d.LastAppends[vid] = last
			}
		}
		location.volumesLock.RUnlock()
		for vid, last := range d.LastAppends {
			if last > d.Newest {
				d.LastAppends[vid] = d.Newest
			}
		}
		if err := d.resume(); err != nil {
			glog.Warningf("read %s: %v", d.fileName, err)
		}
		disks = append(disks, d)
	}
	return
}

// resume takes over the times of an earlier start that was not done with these
// volumes. By now they may have newer records than those they still miss.
func (d *DiskToCatchUp) resume() error {
	data, err := os.ReadFile(d.fileName)
	if os.IsNotExist(err) {
		return nil
	}
	var before DiskToCatchUp
	if err == nil {
		err = json.Unmarshal(data, &before)
	}
	if err != nil {
		return err
	}
	if before.Newest < d.Newest {
		d.Newest = before.Newest
	}
	for vid, last := range before.LastAppends {
		if last < d.LastAppends[vid] {
			d.LastAppends[vid] = last
		}
	}
	return nil
}

// Save keeps what is left for the next start.
func (d *DiskToCatchUp) Save() error {
	if len(d.LastAppends) == 0 {
		if err := os.Remove(d.fileName); !os.IsNotExist(err) {
			return err
		}
		return nil
	}
	data, err := json.Marshal(d)
	if err != nil {
		return err
	}
	if err := util.WriteFile(d.fileName+".tmp", data, 0644); err != nil {
		return err
	}
	if err := os.Rename(d.fileName+".tmp", d.fileName); err != nil {
		return err
	}
	return util.FsyncDir(filepath.Dir(d.fileName))
}

// LastAppendAtNs is when the newest record was appended.
func (v *Volume) LastAppendAtNs() uint64 {
	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()
	return v.lastAppendAtNs
}

// CatchUp applies the records of another replica to a volume that lost some of
// its own in a crash. Not for concurrent use.
type CatchUp struct {
	Volume           *Volume
	Written, Deleted int
	Left             map[NeedleId]struct{} // needles that differ, or may have been vacuumed
	Last             uint64                // when the newest record there was appended

	applied      map[NeedleId]caughtUp
	same         map[NeedleId]uint64 // append times here of needles that equal a record there, so a later delete there is of them
	revision     uint16
	tombstones   []NeedleId // sorted
	maxErasedKey uint64
	vacuumedBy   uint64
}

// caughtUp has the append times of a record there and here, here 0 for a delete.
type caughtUp struct{ theirs, ours uint64 }

// Begin goes before each pass over the other replica's records. It reads which
// needles were deleted here from the .idx: a LevelDB map that an older version
// built does not know.
func (c *CatchUp) Begin() error {
	v := c.Volume
	c.Written, c.Deleted, c.Last, c.Left = 0, 0, 0, make(map[NeedleId]struct{})
	if c.applied == nil {
		c.applied, c.same = make(map[NeedleId]caughtUp), make(map[NeedleId]uint64)
	}
	v.dataFileAccessLock.RLock()
	c.revision = v.CompactionRevision
	v.dataFileAccessLock.RUnlock()

	c.maxErasedKey, c.vacuumedBy = math.MaxUint64, math.MaxUint64
	v.volumeInfoRWLock.RLock()
	if c.revision == 0 {
		c.maxErasedKey = 0
	} else if v.volumeInfo.GetVacuumedCompactionRevision() == uint32(c.revision) {
		c.maxErasedKey = v.volumeInfo.GetVacuumedMaxFileKey()
	}
	v.volumeInfoRWLock.RUnlock()

	indexFile, err := os.Open(v.FileName(".idx"))
	if err != nil {
		return err
	}
	defer indexFile.Close()
	c.tombstones = nil
	var first Offset
	err = idx.WalkIndexFile(indexFile, 0, func(key NeedleId, offset Offset, size Size) error {
		if offset.IsZero() || size.IsDeleted() {
			if c.tombstones == nil {
				first = offset
			}
			c.tombstones = append(c.tombstones, key)
		}
		return nil
	})
	if err != nil || c.tombstones == nil {
		return err
	}
	v.dataFileAccessLock.RLock()
	if v.DataBackend != nil && v.CompactionRevision == c.revision {
		if appendAtNs := v.appendAtNsOf(c.tombstones[0], first, 0); appendAtNs != 0 {
			c.vacuumedBy = appendAtNs + uint64(CatchUpOverlap)
		}
	}
	v.dataFileAccessLock.RUnlock()
	slices.Sort(c.tombstones)
	return nil
}

// appendAtNsOf returns 0 when the record is not there.
func (v *Volume) appendAtNsOf(key NeedleId, offset Offset, size Size) (appendAtNs uint64) {
	if at := findNeedleOffset(v.DataBackend, v.Version(), offset.ToActualOffset(), key, size); at >= 0 {
		appendAtNs, _ = readNeedleAppendAtNs(v.DataBackend, at, size)
	}
	return
}

// deletedHere tells whether a delete of the needle was here before, as far as
// that is known. Only a vacuum erases the trace of one. So there was none if no
// vacuum ran, or if they recorded the largest key they may have erased, as
// volume.check.disk relies on, or if the needle is newer than a tombstone that is
// still here: a vacuum erases all of those.
func (c *CatchUp) deletedHere(n *needle.Needle) (deleted, known bool) {
	_, deleted = slices.BinarySearch(c.tombstones, n.Id)
	return deleted, deleted || uint64(n.Id) > c.maxErasedKey || n.AppendAtNs > c.vacuumedBy
}

// Apply writes or deletes the needle here if this replica missed that. n is as
// the other replica has it, with its append time.
func (c *CatchUp) Apply(n *needle.Needle) error {
	v := c.Volume
	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()

	theirs := n.AppendAtNs // appending n here changes it
	c.Last = max(c.Last, theirs)
	if err := v.checkDeletable(); err != nil {
		return err
	}
	if v.nm == nil || v.DataBackend == nil {
		return fmt.Errorf("volume %d is closed", v.Id)
	}
	if v.CompactionRevision != c.revision {
		return fmt.Errorf("volume %d was vacuumed meanwhile", v.Id)
	}

	last, followed := c.applied[n.Id]
	if followed && theirs <= last.theirs {
		return nil
	}
	delete(c.Left, n.Id)
	nv, found := v.nm.Get(n.Id)
	live := found && !nv.Offset.IsZero() && nv.Size.IsValid()

	if n.Size == 0 {
		// A delete, or a write without data, which looks the same. That is why
		// an empty needle here, which is not live, is not deleted for it.
		if !live {
			return nil
		}
		// What was deleted there can have a later time here: the clocks differ, or
		// Apply wrote it.
		if ours := v.appendAtNsOf(n.Id, nv.Offset, nv.Size); ours >= theirs && ours != c.same[n.Id] {
			return nil
		}
		if _, err := v.doDeleteRequest(n); err != nil {
			return err
		}
		c.applied[n.Id] = caughtUp{theirs: theirs}
		c.Deleted++
		return nil
	}

	deleted, known := c.deletedHere(n)
	if live {
		mine := new(needle.Needle)
		err := mine.ReadData(v.DataBackend, nv.Offset.ToActualOffset(), nv.Size, v.Version())
		if err != nil || mine.Id != n.Id {
			glog.Warningf("volume %d: needle %s does not read back, taking the other replica's: %v", v.Id, n.Id, err)
		} else if mine.Cookie == n.Cookie && mine.Checksum == n.Checksum && bytes.Equal(mine.Data, n.Data) {
			if known && !deleted {
				c.same[n.Id] = mine.AppendAtNs
			}
			return nil
		} else if !followed || mine.AppendAtNs != last.ours {
			c.Left[n.Id] = struct{}{}
			return nil
		}
	} else if found {
		if !followed || last.ours != 0 {
			return nil // the delete here stands
		}
	} else if deleted {
		return nil
	} else if !known {
		c.Left[n.Id] = struct{}{}
		return nil
	}
	if _, _, _, err := v.doWriteRequest(n, true, false); err != nil {
		return err
	}
	c.applied[n.Id], c.same[n.Id] = caughtUp{theirs: theirs, ours: n.AppendAtNs}, n.AppendAtNs
	c.Written++
	return nil
}

// ForEachRecord calls fn for each record in dat, a stretch of another replica's
// version 3 .dat, and returns what is left, which is not a whole record. Damaged
// records are passed over. After an error it is not known where the next record
// starts.
func ForEachRecord(vid needle.VolumeId, dat []byte, maxSize int64, fn func(n *needle.Needle)) (rest []byte, err error) {
	for len(dat) >= NeedleHeaderSize {
		n := new(needle.Needle)
		n.ParseNeedleHeader(dat)
		if n.Id == 0 || n.Size < 0 || int64(n.Size) > maxSize {
			return nil, fmt.Errorf("damaged .dat: needle %s of size %d is no record", n.Id, n.Size)
		}
		end := NeedleHeaderSize + needle.NeedleBodyLength(n.Size, needle.Version3)
		if end > int64(len(dat)) {
			break
		}
		if n.Size > 0 && n.Size <= DataSizeSize || n.ReadNeedleBodyBytes(dat[NeedleHeaderSize:end], needle.Version3) != nil || n.Size > 0 && len(n.Data) == 0 {
			glog.Warningf("volume %d: needle %s of size %d is damaged on the other replica", vid, n.Id, n.Size)
		} else {
			fn(n)
		}
		dat = dat[end:]
	}
	return dat, nil
}
