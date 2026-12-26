package storage

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/idx"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	. "github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// maxZeroTail is how many zeros at the end of a .dat are put down to a power
// loss. More are other damage.
const maxZeroTail = 1024 * 1024

// wholeParts returns how much of the .idx and of the .dat a power loss left
// whole, and when the last record in there was appended, 0 if there is none.
//
// The kernel writes back either file further than the other, so the .idx may
// end in rows for records that are not in the .dat. And the .dat may end in
// zeros: a file system can have its new size on disk, but not yet what was
// appended. If the last record in there is not the one its row is for, there is
// other damage, and that is an error.
func (v *Volume) wholeParts(indexFile *os.File) (idxSize, datSize int64, lastAppendAtNs uint64, err error) {
	version := v.Version()
	fileSize, _, err := v.DataBackend.GetStat()
	if err != nil {
		return 0, 0, 0, err
	}
	if version != needle.Version3 || fileSize > int64(MaxPossibleVolumeSize) {
		return 0, 0, 0, fmt.Errorf("volume %d: version %d with %d bytes is not supported", v.Id, version, fileSize)
	}
	start := max(fileSize-maxZeroTail, 0)
	tail := make([]byte, fileSize-start)
	if _, err = v.DataBackend.ReadAt(tail, start); err != nil && err != io.EOF {
		return 0, 0, 0, err
	}
	if tail = bytes.TrimRight(tail, "\x00"); len(tail) == 0 {
		return 0, 0, 0, fmt.Errorf("volume %d: the .dat ends in more than %d bytes of zeros", v.Id, maxZeroTail)
	}
	// A whole record can end in zeros, too: its padding, and the last bytes of
	// the time before that.
	end := start + int64(len(tail))
	end += (NeedlePaddingSize-end%NeedlePaddingSize)%NeedlePaddingSize + NeedlePaddingSize
	if datSize = fileSize; end < fileSize {
		datSize = end
	}

	stat, err := indexFile.Stat()
	if err != nil {
		return 0, 0, 0, err
	}
	rows := make([]byte, NeedleMapEntrySize*idx.RowsToRead)
	for end := stat.Size() - stat.Size()%NeedleMapEntrySize; end > 0; {
		start := max(end-int64(len(rows)), 0)
		if _, err = indexFile.ReadAt(rows[:end-start], start); err != nil {
			return 0, 0, 0, err
		}
		for at := end - NeedleMapEntrySize; at >= start; at -= NeedleMapEntrySize {
			key, offset, size := idx.IdxFileEntry(rows[at-start : at-start+NeedleMapEntrySize])
			if offset.IsZero() {
				if size.IsDeleted() { // in a tiered or an EC volume, a delete has no record
					idxSize = max(idxSize, at+NeedleMapEntrySize)
				}
				continue
			}
			if needleDiskEnd(offset, size, version) > datSize {
				continue
			}
			last, err := readTailNeedle(v.DataBackend, version, offset.ToActualOffset(), max(size, 0))
			if err == nil && last.Id != key {
				err = fmt.Errorf("it is needle %s", last.Id)
			}
			if err != nil {
				return 0, 0, 0, fmt.Errorf("volume %d: the last record, needle %s at %d: %w", v.Id, key, offset.ToActualOffset(), err)
			}
			return max(idxSize, at+NeedleMapEntrySize), datSize, last.AppendAtNs, nil
		}
		end = start
	}
	return idxSize, datSize, 0, nil
}

// tornEnds tells whether the check at a load failed for what it found. If it was
// for an I/O error in a repair, no other one is tried: the kernel tells only once
// that it gave data up.
func tornEnds(err error) bool {
	return err != nil && (!errors.Is(err, errTailRepair) || errors.Is(err, errTailNotTorn))
}

// markReadOnlyByCheck takes what the check at a load returned for a version 3
// volume that was writable before it. After a failed check, the last append is
// that of the records still whole.
func (v *Volume) markReadOnlyByCheck(indexFile *os.File, err error, wasReadOnly bool) {
	v.noWriteLock.Lock()
	v.readOnlyByCheck = tornEnds(err) && !wasReadOnly && v.Version() == needle.Version3
	v.noWriteLock.Unlock()
	if err != nil {
		if _, _, last, lastErr := v.wholeParts(indexFile); lastErr == nil {
			v.lastAppendAtNs = last
		}
	}
}

// ReadOnlyByCheck tells whether a volume is read-only for no other reason than
// that the check at its load failed.
func (v *Volume) ReadOnlyByCheck() bool {
	v.noWriteLock.RLock()
	defer v.noWriteLock.RUnlock()
	return v.readOnlyByCheck
}

// CutIndexToDat makes a volume writable again that loaded read-only because of
// what a power loss left of the ends of its files, see wholeParts. The records
// are gone, so the rows and the zeros go too, and the volume is loaded again.
// Only for a volume whose missing records another replica is there to give back.
// It returns the number of rows it cut. A volume read-only for any other reason
// is left alone, and one that cannot be loaded for writes stays read-only.
func (v *Volume) CutIndexToDat() (cut int64, err error) {
	if !v.isCompactionInProgress.CompareAndSwap(false, true) {
		return 0, v.compactingError()
	}
	defer v.isCompactionInProgress.Store(false)

	v.dataFileSyncLock.Lock()
	defer v.dataFileSyncLock.Unlock()
	releaseStatus := v.holdStatusForCommit()
	v.dataFileAccessLock.Lock()
	defer v.dataFileAccessLock.Unlock()
	defer releaseStatus()

	if v.nm == nil || v.DataBackend == nil {
		return 0, fmt.Errorf("volume %d is closed", v.Id)
	}
	v.noWriteLock.RLock()
	alone := !v.readOnlyByCheck || v.ioUnavailable || v.writesStopped
	v.noWriteLock.RUnlock()
	if _, _, quarantined := v.getIoErrorState(); alone || quarantined || v.HasRemoteFile() {
		return 0, nil
	}
	if v.tmpNm != nil { // compacted but not committed: a load would take that for the index
		return 0, nil
	}
	indexFile, err := backend.OpenVolumeFile(v.FileName(".idx"), os.O_RDWR)
	if err != nil {
		return 0, err
	}
	defer indexFile.Close()
	stat, err := indexFile.Stat()
	if err != nil {
		return 0, err
	}
	datFileSize, _, err := v.DataBackend.GetStat()
	if err != nil {
		return 0, err
	}
	idxSize, datSize, _, err := v.wholeParts(indexFile)
	if err != nil || idxSize == stat.Size() && datSize == datFileSize {
		return 0, err
	}
	// A database built from the .idx may still have the rows, and a load would go
	// on from there. So it goes first.
	err = errors.Join(os.RemoveAll(v.FileName(".ldb")), os.RemoveAll(v.FileName(".rdb")),
		util.FsyncDir(filepath.Dir(v.FileName(".idx"))))
	if err != nil {
		return 0, err
	}
	cut = (stat.Size() - idxSize) / NeedleMapEntrySize
	glog.Warningf("volume %d: a power loss left %d rows in the .idx without a record in the .dat, and %d bytes of zeros at its end; cutting both off",
		v.Id, cut, datFileSize-datSize)
	// The kernel tells only once that it gave data up, so if anything fails from
	// here on, another try could not be trusted.
	v.noWriteLock.Lock()
	v.readOnlyByCheck = false
	v.noWriteLock.Unlock()
	err = errors.Join(indexFile.Truncate(idxSize), indexFile.Sync())
	if err == nil && datSize < datFileSize {
		err = errors.Join(v.DataBackend.Truncate(datSize), v.DataBackend.Sync())
	}
	if err != nil {
		return 0, fmt.Errorf("cut volume %d to %d bytes of .idx and %d of .dat: %w", v.Id, idxSize, datSize, err)
	}

	v.nm.Close()
	v.nm = nil
	os.Remove(v.IndexFileName() + ".sdx") // it has the rows, too
	closeErr := v.DataBackend.Close()     // it syncs, too
	if closeErr != nil {
		glog.Errorf("volume %d stays read-only: close %s: %v", v.Id, v.FileName(".dat"), closeErr)
	}
	v.DataBackend = nil
	stats.VolumeServerVolumeGauge.WithLabelValues(v.Collection, "volume").Dec()

	reload := func(readOnly bool) error {
		v.noWriteLock.Lock()
		_, _, quarantined := v.getIoErrorState()
		v.noWriteOrDelete = readOnly || quarantined
		v.noWriteLock.Unlock()
		return v.load(true, false, v.needleMapKind, 0, v.Version())
	}
	if err = reload(closeErr != nil); err != nil {
		// It could be read before, so it goes back to that rather than away.
		glog.Errorf("volume %d: load with the .idx cut: %v; loading it read-only again", v.Id, err)
		if readOnlyErr := reload(true); readOnlyErr != nil {
			return cut, fmt.Errorf("load volume %d with its .idx cut to %d bytes: %w", v.Id, idxSize, errors.Join(err, readOnlyErr))
		}
	}
	return cut, nil
}
