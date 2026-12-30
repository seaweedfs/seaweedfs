package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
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
	Newest      uint64                      // when the newest record in all volumes was appended, about when the disk last took writes
	LastAppends map[needle.VolumeId]uint64  // the same for each volume to compare
	Torn        map[needle.VolumeId]bool    `json:",omitempty"` // those that a power loss left read-only
	Volumes     map[needle.VolumeId]*Volume `json:"-"`
	fileName    string
	saved       []byte
}

// ReplicasToCatchUp returns what is to be compared on each disk, along with what
// an earlier start left. It is to be called before the volumes take writes. No
// record from after now counts as the newest: its time is wrong, unless now is.
func (s *Store) ReplicasToCatchUp(now uint64) (disks []*DiskToCatchUp) {
	for _, location := range s.Locations {
		d := &DiskToCatchUp{LastAppends: make(map[needle.VolumeId]uint64), Torn: make(map[needle.VolumeId]bool),
			Volumes: make(map[needle.VolumeId]*Volume), fileName: filepath.Join(location.Directory, "catch_up.json")}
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
				d.LastAppends[vid], d.Volumes[vid] = last, v
			}
		}
		location.volumesLock.RUnlock()
		if err := d.resume(); err != nil {
			glog.Warningf("replica catch-up: what an earlier start left is not known: %v", err)
		}
		disks = append(disks, d)
	}
	return
}

// resume takes over what an earlier start noted of the volumes that it was not
// done with. By now they may have newer records than those they still miss, and
// torn ones may be writable again.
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
	for vid := range before.Torn {
		if d.Volumes[vid] != nil {
			d.Torn[vid] = true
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
	if err != nil || bytes.Equal(data, d.saved) {
		return err
	}
	if err := util.WriteFile(d.fileName+".tmp", data, 0644); err != nil {
		return err
	}
	if err := os.Rename(d.fileName+".tmp", d.fileName); err != nil {
		return err
	}
	if err := util.FsyncDir(filepath.Dir(d.fileName)); err != nil {
		return err
	}
	d.saved = data
	return nil
}

// LastAppendAtNs is when the newest record was appended.
func (v *Volume) LastAppendAtNs() uint64 {
	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()
	return v.lastAppendAtNs
}

// CatchUp applies the records of another replica to a volume that lost some of
// its own in a crash. It keeps nothing that another try, maybe after another
// start, would need. Not for concurrent use.
type CatchUp struct {
	Volume           *Volume
	Written, Deleted int
	Left             map[NeedleId]struct{} // needles that differ, and it is not known which replica is right
	Last             uint64                // when the newest record there was appended

	datSize      int64 // when the pass began
	revision     uint16
	tombstones   []NeedleId // sorted
	maxErasedKey uint64
	vacuumedBy   uint64
}

// Begin goes before each pass over the other replica's records. It reads which
// needles were deleted here from the .idx: a LevelDB map that an older version
// built does not know.
func (c *CatchUp) Begin() error {
	v := c.Volume
	if c.Left == nil {
		c.Left = make(map[NeedleId]struct{})
	}
	var err error
	v.dataFileAccessLock.RLock()
	c.revision = v.CompactionRevision
	if v.DataBackend != nil { // else Apply fails
		c.datSize, _, err = v.DataBackend.GetStat()
	}
	v.dataFileAccessLock.RUnlock()
	if err != nil {
		return err
	}

	c.maxErasedKey, c.vacuumedBy = math.MaxUint64, math.MaxUint64
	v.volumeInfoRWLock.RLock()
	if v.volumeInfo.GetVacuumedCompactionRevision() == uint32(c.revision) { // all 0 if no vacuum ran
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
		_, appendAtNs, readErr := v.recordOf(c.tombstones[0], first, 0)
		if err = readErr; appendAtNs != 0 {
			c.vacuumedBy = appendAtNs + uint64(CatchUpOverlap)
		}
	}
	v.dataFileAccessLock.RUnlock()
	slices.Sort(c.tombstones)
	return err
}

// recordOf returns the cookie and the append time of a record, 0 when it is not
// there. The error is for a read that was refused.
func (v *Volume) recordOf(key NeedleId, offset Offset, size Size) (cookie Cookie, appendAtNs uint64, err error) {
	at, err := findNeedleOffset(v.DataBackend, v.Version(), offset.ToActualOffset(), key, size)
	if err != nil || at < 0 {
		return 0, 0, err
	}
	n, _, _, headerErr := needle.ReadNeedleHeader(v.DataBackend, v.Version(), at)
	if headerErr == nil {
		cookie = n.Cookie
	}
	appendAtNs, err = readNeedleAppendAtNs(v.DataBackend, at, size)
	if err = errors.Join(headerErr, err); !errors.Is(err, backend.ErrDiskHangs) {
		err = nil
	}
	return cookie, appendAtNs, err
}

// deletedHere tells whether a delete of the needle was here before, as far as
// that is known. Only a vacuum erases the trace of one. So there was none if no
// vacuum ran, or if they recorded the largest key they may have erased, as
// volume.check.disk relies on, or if n is newer than a tombstone that is still
// here: a vacuum erases all of those.
func (c *CatchUp) deletedHere(n *needle.Needle) (deleted, known bool) {
	_, deleted = slices.BinarySearch(c.tombstones, n.Id)
	return deleted, deleted || uint64(n.Id) > c.maxErasedKey || n.AppendAtNs > c.vacuumedBy
}

// Apply writes or deletes the needle here if this replica missed that. n is a
// record of the other replica, with its append time. has tells whether n is what
// that replica has now, or if n is a delete, whether it has the needle at all.
func (c *CatchUp) Apply(n *needle.Needle, has func(n *needle.Needle) (bool, error)) error {
	v := c.Volume
	c.Last = max(c.Last, n.AppendAtNs)
	v.dataFileAccessLock.RLock()
	missed, err := c.missed(n)
	v.dataFileAccessLock.RUnlock()
	if err != nil || !missed {
		return err
	}
	// A record that is outdated by now is followed by another one, or by what a
	// client does, which gets here, too.
	if there, err := has(n); err != nil || there == (n.Size == 0) {
		return err
	}

	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()
	if missed, err = c.missed(n); err != nil || !missed { // a client was faster
		return err
	}
	if n.Size == 0 {
		if _, err = v.doDeleteRequest(n); err == nil {
			c.Deleted++
		}
		return err
	}
	if _, found := v.nm.Get(n.Id); found {
		glog.Warningf("volume %d: needle %s does not read back, taking the other replica's", v.Id, n.Id)
	}
	if _, _, _, err = v.doWriteRequest(n, true, false); err == nil {
		c.Written++
	}
	return err
}

// missed tells whether this replica lacks what n says.
func (c *CatchUp) missed(n *needle.Needle) (bool, error) {
	v := c.Volume
	if err := v.CheckDeletable(); err != nil {
		return false, err
	}
	if v.nm == nil || v.DataBackend == nil {
		return false, fmt.Errorf("volume %d is closed", v.Id)
	}
	if v.CompactionRevision != c.revision {
		return false, fmt.Errorf("volume %d was vacuumed meanwhile", v.Id)
	}

	delete(c.Left, n.Id)
	nv, found, err := v.lookup(n.Id)
	if err != nil {
		return false, err
	}
	if found && nv.Offset.ToActualOffset() >= c.datSize {
		return false, nil // a client has written it since, and that may not be there yet
	}
	deleted, known := c.deletedHere(n)
	if !found || nv.Offset.IsZero() || nv.Size.IsDeleted() || nv.Size == 0 && n.Size > 0 {
		if n.Size == 0 || found || deleted {
			return false, nil // nothing to delete, or the delete here stands
		}
		if known {
			return true, nil
		}
		c.Left[n.Id] = struct{}{}
		return false, nil
	}
	if n.Size > 0 {
		mine := new(needle.Needle)
		err := mine.ReadData(v.DataBackend, nv.Offset.ToActualOffset(), nv.Size, v.Version())
		if errors.Is(err, backend.ErrDiskHangs) {
			return false, err
		}
		// A write does not replace a record with another cookie.
		if err != nil || mine.Id != n.Id && mine.Cookie == n.Cookie {
			return true, nil
		}
		if mine.Cookie == n.Cookie && mine.Checksum == n.Checksum && bytes.Equal(mine.Data, n.Data) {
			return false, nil
		}
	} else {
		// The clocks may differ. When no delete of this file ever was here, this one
		// is missing even if it seems older. And a needle without data may be what a
		// load made of that delete, if its row in the .idx was lost.
		cookie, ours, err := v.recordOf(n.Id, nv.Offset, nv.Size)
		if err != nil {
			return false, err
		}
		if ours < n.AppendAtNs || !deleted && (known || nv.Size == 0) && cookie == n.Cookie && ours < n.AppendAtNs+uint64(CatchUpOverlap) {
			return true, nil
		}
	}
	c.Left[n.Id] = struct{}{}
	return false, nil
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
