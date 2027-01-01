package storage

import (
	"fmt"
	"io"
	"path/filepath"
	"sync/atomic"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"golang.org/x/sync/singleflight"

	"github.com/seaweedfs/seaweedfs/weed/util/mem"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	. "github.com/seaweedfs/seaweedfs/weed/storage/types"
)

const PagedReadLimit = 1024 * 1024

// A range carries no checksum of its own, so a ranged read checks the whole
// needle's CRC the first time any range of it is read, recording the CRC of
// each block on the way. verifiedNeedles keeps those block CRCs, and later
// ranges check just the blocks they cover, so damage that appears after the
// first check is still caught. Entries are per volume load, so a remounted
// copy or a compaction is checked again, and concurrent first reads of a
// needle share one check.
var (
	verifiedNeedles, _ = lru.New[verifiedNeedle, []needle.CRC](64 * 1024)
	verifyingNeedles   singleflight.Group
	volumeLoads        atomic.Uint64
)

const (
	rangeCheckBlocks       = 64
	minRangeCheckBlockSize = 64 * 1024
)

// rangeCheckBlockSize keeps a needle to 64 blocks, each 64 KiB to 1 MiB.
func rangeCheckBlockSize(dataSize int64) int64 {
	blockSize := int64(minRangeCheckBlockSize)
	for blockSize < PagedReadLimit && dataSize > rangeCheckBlocks*blockSize {
		blockSize *= 2
	}
	return blockSize
}

type verifiedNeedle struct {
	loadGeneration uint64
	id             NeedleId
	appendAtNs     uint64
	checksum       needle.CRC
}

// noIndexError is the answer of a volume without an index. A closed volume is gone from
// this server, while one that failed to load still has its files.
func (v *Volume) noIndexError() error {
	if v.closed.Load() {
		return ErrorNotFound
	}
	return fmt.Errorf("volume %d has no index until it is loaded again", v.Id)
}

// lookup is v.nm.Get with the error of an index that could not be read, which does
// not tell that the needle is gone.
func (v *Volume) lookup(id NeedleId) (nv *needle_map.NeedleValue, ok bool, err error) {
	if nv, ok, err = v.searchIndex(id); err != nil {
		v.checkReadWriteError(err)
	}
	return nv, ok, err
}

// searchIndex is lookup for a caller that counts the error itself.
func (v *Volume) searchIndex(id NeedleId) (nv *needle_map.NeedleValue, ok bool, err error) {
	switch nm := v.nm.(type) {
	case *SortedFileNeedleMap:
		// The index of a read-only volume is a file: the lookup is one of the reads
		// of its disk, and refused while that hangs.
		reads := backend.DiskReadsOf(filepath.Dir(nm.dbFileName))
		if err = reads.Begin(); err != nil {
			return nil, false, err
		}
		nv, ok, err = nm.lookup(id)
		reads.End()
	case *LevelDbNeedleMap:
		nv, ok, err = nm.lookup(id)
	default:
		nv, ok = v.nm.Get(id)
	}
	return nv, ok, err
}

// read fills in Needle content by looking up n.Id from NeedleMapper
func (v *Volume) readNeedle(n *needle.Needle, readOption *ReadOption, onReadSizeFn func(size Size)) (count int, err error) {
	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()

	if err := v.UnavailableError(); err != nil {
		return 0, err
	}

	if v.nm == nil {
		return -1, v.noIndexError()
	}

	nv, ok, err := v.lookup(n.Id)
	if err != nil {
		return 0, err
	}
	if !ok || nv.Offset.IsZero() {
		return -1, ErrorNotFound
	}
	readSize := nv.Size
	if readSize.IsDeleted() {
		if readOption != nil && readOption.ReadDeleted && readSize != TombstoneFileSize {
			glog.V(3).Infof("reading deleted %s", n)
			stats.VolumeServerHandlerCounter.WithLabelValues(stats.ReadDeletedNeedle).Inc()
			readSize = -readSize
		} else {
			return -1, ErrorDeleted
		}
	}
	if readSize == 0 {
		// An empty file still has a cookie, which callers compare with theirs.
		stored, err := v.readNeedleHeaderOf(n.Id, nv.Offset, readSize)
		if err != nil {
			return 0, err
		}
		v.checkReadWriteError(nil)
		n.Cookie = stored.Cookie
		return 0, nil
	}
	if onReadSizeFn != nil {
		onReadSizeFn(readSize)
	}
	// A version 1 needle has no data size field and no metadata after its
	// data, which ReadNeedleMeta relies on, so it is always read in full.
	if readOption != nil && readOption.AttemptMetaOnly && v.Version() != needle.Version1 && (readOption.MustMetaOnly || readOption.HasRange || readSize > PagedReadLimit) {
		readOption.VolumeRevision = v.SuperBlock.CompactionRevision
		id := n.Id
		err = n.ReadNeedleMeta(v.DataBackend, nv.Offset.ToActualOffset(), readSize, v.Version())
		if err == needle.ErrorSizeMismatch && OffsetSize == 4 {
			readOption.IsOutOfRange = true
			err = n.ReadNeedleMeta(v.DataBackend, nv.Offset.ToActualOffset()+int64(MaxPossibleVolumeSize), readSize, v.Version())
		}
		if err != nil {
			v.checkReadWriteError(err)
			return 0, err
		}
		if n.Id != id {
			glog.V(0).Infof("volume %d index entry for needle %x resolves to needle %x; reporting not-found",
				v.Id, uint64(id), uint64(n.Id))
			return -1, ErrorNotFound
		}
		// Without data the record is damaged, which the full read reports. A
		// must-meta-only read, which only a delete makes, ends here also for a
		// compressed needle: of the data, it needs only that of a chunk manifest.
		if !n.IsChunkedManifest() && (readOption.MustMetaOnly || !n.IsCompressed() && n.DataSize > 0) {
			readOption.IsMetaOnly = true
			readOption.metaOffset = nv.Offset
			// A must-meta-only read ends here, so its success may reset the
			// streak. For a streamed GET the meta read precedes the payload read,
			// which reports the outcome itself.
			if readOption.MustMetaOnly {
				v.checkReadWriteError(nil)
			}
		}
	}
	if readOption == nil || !readOption.IsMetaOnly {
		err = n.ReadData(v.DataBackend, nv.Offset.ToActualOffset(), readSize, v.Version())
		v.checkReadWriteError(err)
		if err != nil {
			return 0, err
		}
	}
	count = int(n.DataSize)
	if !isNeedleTtlExpired(n, time.Now()) {
		return
	}
	return -1, ErrorNotFound
}

// isNeedleTtlExpired applies the needle's own TTL, counted from its append
// time, or from its last-modified time on versions that do not record one.
func isNeedleTtlExpired(n *needle.Needle, now time.Time) bool {
	if !n.HasTtl() || n.Ttl == nil || !n.HasLastModifiedDate() {
		return false
	}
	ttlMinutes := n.Ttl.Minutes()
	if ttlMinutes == 0 {
		return false
	}
	writtenAt := time.Unix(0, int64(n.AppendAtNs))
	if n.AppendAtNs == 0 {
		if n.LastModified == 0 {
			return false
		}
		writtenAt = time.Unix(int64(n.LastModified), 0)
	}
	return !now.Before(writtenAt.Add(time.Duration(ttlMinutes) * time.Minute))
}

// LookupNeedle returns the needle map size of id without reading its record,
// so a needle past its TTL still counts as present.
func (v *Volume) LookupNeedle(id NeedleId) (size Size, found bool, err error) {
	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()

	if err := v.UnavailableError(); err != nil {
		return 0, false, err
	}
	if v.nm == nil {
		return 0, false, v.noIndexError()
	}
	nv, ok, err := v.lookup(id)
	if err != nil || !ok || nv.Offset.IsZero() {
		return 0, false, err
	}
	return nv.Size, true, nil
}

// ReadNeedleHeader reads id's record without its payload, whatever the
// needle's flags: the header, and from version 2 on the fields after the
// payload, so a needle past its TTL is not found, as readNeedle reports it.
// With readDeleted it reads a deleted needle's record, as readNeedle does.
func (v *Volume) ReadNeedleHeader(id NeedleId, readDeleted bool) (*needle.Needle, error) {
	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()

	if err := v.UnavailableError(); err != nil {
		return nil, err
	}
	if v.nm == nil {
		return nil, v.noIndexError()
	}
	nv, ok, err := v.lookup(id)
	if err != nil {
		return nil, err
	}
	if !ok || nv.Offset.IsZero() {
		return nil, ErrorNotFound
	}
	size := nv.Size
	if size.IsDeleted() {
		if !readDeleted || size == TombstoneFileSize {
			return nil, ErrorDeleted
		}
		size = -size
	}
	return v.readNeedleHeaderOf(id, nv.Offset, size)
}

// readNeedleHeaderOf reads id's record at the index entry's offset, for a
// caller holding dataFileAccessLock.
func (v *Volume) readNeedleHeaderOf(id NeedleId, entryOffset Offset, size Size) (*needle.Needle, error) {
	offset := entryOffset.ToActualOffset()
	n, err := v.readNeedleHeaderAt(offset, size)
	if err == needle.ErrorSizeMismatch && OffsetSize == 4 {
		n, err = v.readNeedleHeaderAt(offset+int64(MaxPossibleVolumeSize), size)
	}
	if err != nil {
		v.checkReadWriteError(err)
		return nil, err
	}
	if n.Id != id || isNeedleTtlExpired(n, time.Now()) {
		return nil, ErrorNotFound
	}
	return n, nil
}

// A version 1 record has no fields after its data, and no TTL.
func (v *Volume) readNeedleHeaderAt(offset int64, size Size) (*needle.Needle, error) {
	if v.Version() != needle.Version1 {
		n := new(needle.Needle)
		return n, n.ReadNeedleMeta(v.DataBackend, offset, size, v.Version())
	}
	n, _, _, err := needle.ReadNeedleHeader(v.DataBackend, v.Version(), offset)
	if err == nil && n.Size != size {
		err = needle.ErrorSizeMismatch
	}
	return n, err
}

// NoteMetaOnlySuccess records a request that ended at the metadata read
// (e.g. a HEAD or a cookie mismatch), so its success may reset the streak —
// unlike a meta read that precedes a payload read.
func (v *Volume) NoteMetaOnlySuccess() {
	v.checkReadWriteError(nil)
}

// NoteClientRead records a client read of the volume. It runs on every read,
// so within the same second it only loads; the time never moves backwards.
func (v *Volume) NoteClientRead() {
	now := time.Now().Unix()
	for {
		last := v.lastReadAtSecond.Load()
		if last >= now || v.lastReadAtSecond.CompareAndSwap(last, now) {
			return
		}
	}
}

// ReadStats returns the unix second of the last client read, 0 if none yet,
// and the second counting started.
func (v *Volume) ReadStats() (lastReadAtSecond, countedSinceSecond int64) {
	return v.lastReadAtSecond.Load(), v.readsCountedSince.Load()
}

// read needle at a specific offset
func (v *Volume) readNeedleMetaAt(n *needle.Needle, offset int64, size int32) (err error) {
	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()

	if err := v.UnavailableError(); err != nil {
		return err
	}

	if v.DataBackend == nil {
		return v.noIndexError()
	}

	// read deleted needle meta data
	if size < 0 {
		size = 0
	}
	err = n.ReadNeedleMeta(v.DataBackend, offset, Size(size), v.Version())
	if err == needle.ErrorSizeMismatch && OffsetSize == 4 {
		err = n.ReadNeedleMeta(v.DataBackend, offset+int64(MaxPossibleVolumeSize), Size(size), v.Version())
	}
	if err != nil {
		return err
	}
	return nil
}

// verifyMovedRecord checks that the record a compaction moved is the one n's
// metadata came from, not a replacement of the same size, and sets
// IsOutOfRange for where it now lies.
func (v *Volume) verifyMovedRecord(n *needle.Needle, moved *needle_map.NeedleValue, found bool, readOption *ReadOption) error {
	if !found || moved.Offset.IsZero() || moved.Size != n.Size {
		return ErrorNotFound
	}
	m := new(needle.Needle)
	readOption.IsOutOfRange = false
	err := m.ReadNeedleMeta(v.DataBackend, moved.Offset.ToActualOffset(), moved.Size, v.Version())
	if err == needle.ErrorSizeMismatch && OffsetSize == 4 {
		readOption.IsOutOfRange = true
		err = m.ReadNeedleMeta(v.DataBackend, moved.Offset.ToActualOffset()+int64(MaxPossibleVolumeSize), moved.Size, v.Version())
	}
	if err != nil {
		v.checkReadWriteError(err)
		return fmt.Errorf("ReadNeedleMeta of moved needle: %w", err)
	}
	// Compaction rewrites a pre-3.09 checksum in the current encoding.
	if m.AppendAtNs != n.AppendAtNs || (m.Checksum != n.Checksum && uint32(n.Checksum) != m.Checksum.Value()) {
		return ErrorNotFound
	}
	return nil
}

// read fills in Needle content by looking up n.Id from NeedleMapper
func (v *Volume) readNeedleDataInto(n *needle.Needle, readOption *ReadOption, writer io.Writer, offset int64, size int64) (err error) {
	dataSize := int64(n.DataSize)
	if size <= 0 || (offset == 0 && size == dataSize) {
		return v.streamNeedleData(n, readOption, writer, offset, size)
	}
	// Check the CRC before writing any byte of the range, so a damaged
	// replica fails the read and the reader tries another copy.
	crcs, err := v.verifiedNeedleBlocks(n, readOption)
	if err != nil {
		return err
	}
	blockSize := rangeCheckBlockSize(dataSize)
	start := offset / blockSize * blockSize
	end := (offset + size + blockSize - 1) / blockSize * blockSize
	if end > dataSize {
		end = dataSize
	}
	checker := &rangeBlockChecker{writer: writer, blockSize: blockSize, crcs: crcs, pos: start, from: offset, to: offset + size, end: end}
	defer checker.free()
	if err = v.streamNeedleData(n, readOption, checker, start, end-start); err != nil {
		return err
	}
	if checker.pos != end {
		return fmt.Errorf("ReadNeedleData: needle %v,%v ended at %d of %d", v.Id, n.Id, checker.pos, end)
	}
	return nil
}

func (v *Volume) verifiedNeedleBlocks(n *needle.Needle, readOption *ReadOption) ([]needle.CRC, error) {
	key := verifiedNeedle{v.loadGeneration.Load(), n.Id, n.AppendAtNs, n.Checksum}
	if crcs, ok := verifiedNeedles.Get(key); ok {
		return crcs, nil
	}
	crcs, err, _ := verifyingNeedles.Do(fmt.Sprint(key), func() (any, error) {
		dataSize := int64(n.DataSize)
		blocks := &needleBlockCRCs{blockSize: rangeCheckBlockSize(dataSize)}
		if err := v.streamNeedleData(n, readOption, blocks, 0, dataSize); err != nil {
			return nil, err
		}
		if blocks.pos != dataSize {
			return nil, fmt.Errorf("ReadNeedleData: needle %v,%v ended at %d of %d", v.Id, n.Id, blocks.pos, dataSize)
		}
		if blocks.pos%blocks.blockSize != 0 {
			blocks.crcs = append(blocks.crcs, blocks.crc)
		}
		// A reload during the check may have swapped the data file.
		if v.loadGeneration.Load() == key.loadGeneration {
			verifiedNeedles.Add(key, blocks.crcs)
		}
		return blocks.crcs, nil
	})
	if err != nil {
		return nil, err
	}
	return crcs.([]needle.CRC), nil
}

// needleBlockCRCs records the CRC of each block the verification pass reads.
type needleBlockCRCs struct {
	blockSize int64
	pos       int64
	crc       needle.CRC
	crcs      []needle.CRC
}

func (b *needleBlockCRCs) Write(p []byte) (int, error) {
	written := len(p)
	for len(p) > 0 {
		k := len(p)
		if left := b.blockSize - b.pos%b.blockSize; int64(k) > left {
			k = int(left)
		}
		b.crc = b.crc.Update(p[:k])
		b.pos += int64(k)
		p = p[k:]
		if b.pos%b.blockSize == 0 {
			b.crcs = append(b.crcs, b.crc)
			b.crc = 0
		}
	}
	return written, nil
}

// rangeBlockChecker reads whole blocks around [from, to) and writes the bytes
// of the range once their block matches the CRC the verification recorded.
type rangeBlockChecker struct {
	writer        io.Writer
	blockSize     int64
	crcs          []needle.CRC
	pos, from, to int64
	end           int64
	crc           needle.CRC
	held          []byte
}

func (c *rangeBlockChecker) Write(p []byte) (int, error) {
	written := len(p)
	for len(p) > 0 {
		k := len(p)
		if left := c.blockSize - c.pos%c.blockSize; int64(k) > left {
			k = int(left)
		}
		if left := c.end - c.pos; int64(k) > left {
			k = int(left)
		}
		if k <= 0 {
			return 0, fmt.Errorf("ReadNeedleData: %d bytes past the range end %d", len(p), c.end)
		}
		c.crc = c.crc.Update(p[:k])
		if lo, hi := max(c.pos, c.from), c.pos+int64(k); lo < c.to && hi > c.from {
			if hi > c.to {
				hi = c.to
			}
			if c.held == nil {
				c.held = mem.Allocate(int(c.blockSize))[:0]
			}
			c.held = append(c.held, p[lo-c.pos:hi-c.pos]...)
		}
		c.pos += int64(k)
		p = p[k:]
		if c.pos%c.blockSize == 0 || c.pos == c.end {
			block := (c.pos - 1) / c.blockSize
			if block >= int64(len(c.crcs)) || c.crc != c.crcs[block] {
				stats.VolumeServerHandlerCounter.WithLabelValues(stats.ErrorCRC).Inc()
				return 0, fmt.Errorf("checksum mismatch in block %d of the needle", block)
			}
			c.crc = 0
			if len(c.held) > 0 {
				if _, err := c.writer.Write(c.held); err != nil {
					return 0, err
				}
				c.held = c.held[:0]
			}
		}
	}
	return written, nil
}

func (c *rangeBlockChecker) free() {
	if c.held != nil {
		mem.Free(c.held[:cap(c.held)])
	}
}

func (v *Volume) streamNeedleData(n *needle.Needle, readOption *ReadOption, writer io.Writer, offset int64, size int64) (err error) {
	if !readOption.HasSlowRead {
		v.dataFileAccessLock.RLock()
		defer v.dataFileAccessLock.RUnlock()
	}

	if readOption.HasSlowRead {
		v.dataFileAccessLock.RLock()
	}
	if err := v.UnavailableError(); err != nil {
		if readOption.HasSlowRead {
			v.dataFileAccessLock.RUnlock()
		}
		return err
	}
	if v.nm == nil {
		if readOption.HasSlowRead {
			v.dataFileAccessLock.RUnlock()
		}
		return v.noIndexError()
	}
	nv, ok, err := v.lookup(n.Id)
	if readOption.HasSlowRead {
		v.dataFileAccessLock.RUnlock()
	}

	if err != nil {
		return err
	}
	if !ok || nv.Offset.IsZero() {
		return ErrorNotFound
	}
	readSize := nv.Size
	if readSize.IsDeleted() {
		if readOption != nil && readOption.ReadDeleted && readSize != TombstoneFileSize {
			glog.V(3).Infof("reading deleted %s", n)
			readSize = -readSize
		} else {
			return ErrorDeleted
		}
	}
	if readSize == 0 {
		return nil
	}
	// Stream the record the metadata came from: the index may already point
	// at a replacement, whose bytes must not go out under the old headers.
	if !readOption.metaOffset.IsZero() {
		nv = &needle_map.NeedleValue{Key: n.Id, Offset: readOption.metaOffset, Size: n.Size}
	}

	actualOffset := nv.Offset.ToActualOffset()
	if readOption.IsOutOfRange {
		actualOffset += int64(MaxPossibleVolumeSize)
	}

	buf := mem.Allocate(min(readOption.ReadBufferSize, int(size)))
	// A full-needle read holds the last page back in `pending` until the CRC
	// matches; `spare` is a second buffer swapped in so the held page is not
	// overwritten while streaming.
	var spare []byte
	defer func() {
		mem.Free(buf)
		if spare != nil {
			mem.Free(spare)
		}
	}()

	// The header is not part of the streamed body, so verify the indexed
	// offset really holds this needle before sending another needle's data.
	// A slow read dropped the access lock after the index lookup; take it
	// back for the probe so a compaction commit cannot swap the backend
	// under it, and resolve the offset the way the streaming loop does.
	probeHeader := func() error {
		if v.DataBackend == nil {
			return v.noIndexError() // closed since the lookup
		}
		if readOption.VolumeRevision != v.SuperBlock.CompactionRevision {
			if v.nm == nil {
				return v.noIndexError()
			}
			refreshed, found, err := v.lookup(n.Id)
			if err != nil {
				return err
			}
			if err := v.verifyMovedRecord(n, refreshed, found, readOption); err != nil {
				return err
			}
			nv = refreshed
			actualOffset = nv.Offset.ToActualOffset()
			if readOption.IsOutOfRange {
				actualOffset += int64(MaxPossibleVolumeSize)
			}
			readOption.VolumeRevision = v.SuperBlock.CompactionRevision
			readOption.metaOffset = nv.Offset
		}
		header := make([]byte, NeedleHeaderSize)
		headerCount, headerErr := v.DataBackend.ReadAt(header, actualOffset)
		if headerErr == io.EOF && headerCount == NeedleHeaderSize {
			headerErr = nil
		}
		if headerErr != nil {
			if headerErr != io.EOF {
				v.checkReadWriteError(headerErr)
			}
			return fmt.Errorf("ReadNeedleData header: %w", headerErr)
		}
		probe := new(needle.Needle)
		probe.ParseNeedleHeader(header)
		recordSize := nv.Size
		if recordSize < 0 {
			recordSize = -recordSize
		}
		if probe.Id != n.Id || probe.Size != recordSize {
			glog.V(0).Infof("volume %d index entry for needle %x resolves to needle %x; reporting not-found",
				v.Id, uint64(n.Id), uint64(probe.Id))
			return ErrorNotFound
		}
		return nil
	}
	if readOption.HasSlowRead {
		v.dataFileAccessLock.RLock()
	}
	probeErr := probeHeader()
	if readOption.HasSlowRead {
		v.dataFileAccessLock.RUnlock()
	}
	if probeErr != nil {
		return probeErr
	}

	// read needle data
	crc := needle.CRC(0)
	var pending []byte
	checkCRC := offset == 0 && size == int64(n.DataSize)
	for x := offset; x < offset+size; x += int64(len(buf)) {

		if readOption.HasSlowRead {
			v.dataFileAccessLock.RLock()
			if err := v.UnavailableError(); err != nil {
				v.dataFileAccessLock.RUnlock()
				return err
			}
			if v.DataBackend == nil {
				v.dataFileAccessLock.RUnlock()
				return v.noIndexError() // closed since the last page
			}
		}
		// possibly re-read needle offset if volume is compacted
		if readOption.VolumeRevision != v.SuperBlock.CompactionRevision {
			if v.nm == nil {
				if readOption.HasSlowRead {
					v.dataFileAccessLock.RUnlock()
				}
				return v.noIndexError()
			}
			// the volume is compacted
			nv, ok, err = v.lookup(n.Id)
			if err == nil {
				err = v.verifyMovedRecord(n, nv, ok, readOption)
			}
			if err != nil {
				if readOption.HasSlowRead {
					v.dataFileAccessLock.RUnlock()
				}
				return err
			}
			actualOffset = nv.Offset.ToActualOffset()
			if readOption.IsOutOfRange {
				actualOffset += int64(MaxPossibleVolumeSize)
			}
			readOption.VolumeRevision = v.SuperBlock.CompactionRevision
			readOption.metaOffset = nv.Offset
		}
		count, err := n.ReadNeedleData(v.DataBackend, actualOffset, buf, x)
		if readOption.HasSlowRead {
			v.dataFileAccessLock.RUnlock()
		}
		// Thread the underlying read error through the EIO tracker.
		// Without this, large/range GETs through readNeedleDataInto
		// would never trip IoErrorTolerance even on a failing disk.
		// io.EOF is treated as a clean end-of-stream below, not an
		// error.
		if err != nil && err != io.EOF {
			v.checkReadWriteError(err)
		}

		toWrite := min(count, int(offset+size-x))
		if toWrite > 0 {
			crc = crc.Update(buf[0:toWrite])
			// The CRC is known only after the last byte; hold each page until
			// the next one is read so a bad needle is never fully written.
			if checkCRC {
				if pending != nil {
					if _, err = writer.Write(pending); err != nil {
						return fmt.Errorf("ReadNeedleData write: %w", err)
					}
				}
				pending = buf[:toWrite]
				if x+int64(len(buf)) < offset+size {
					if spare == nil {
						spare = mem.Allocate(len(buf))
					}
					buf, spare = spare, buf
				}
			} else if _, err = writer.Write(buf[0:toWrite]); err != nil {
				return fmt.Errorf("ReadNeedleData write: %w", err)
			}
		}
		if err != nil {
			if err == io.EOF {
				err = nil
				break
			}
			return fmt.Errorf("ReadNeedleData: %w", err)
		}
		if count <= 0 {
			break
		}
	}
	if checkCRC && (n.Checksum != crc && uint32(n.Checksum) != crc.Value()) {
		// the crc.Value() function is to be deprecated. this double checking is for backward compatibility
		// with seaweed version using crc.Value() instead of uint32(crc), which appears in commit 056c480eb
		// and switch appeared in version 3.09.
		// pending is the last page and is intentionally not written.
		stats.VolumeServerHandlerCounter.WithLabelValues(stats.ErrorCRC).Inc()
		return fmt.Errorf("ReadNeedleData checksum %v expected %v for Needle: %v,%v", crc, n.Checksum, v.Id, n)
	}
	// The read succeeded only once the checksum passes; a failed needle
	// leaves the io error streak untouched, matching the streamed path. A
	// ranged read's verification pass leaves it alone too: the range read
	// that follows reports the outcome.
	if _, verifying := writer.(*needleBlockCRCs); !verifying {
		v.checkReadWriteError(nil)
	}
	if pending != nil {
		if _, err = writer.Write(pending); err != nil {
			return fmt.Errorf("ReadNeedleData write: %w", err)
		}
	}
	return nil

}

func min(x, y int) int {
	if x < y {
		return x
	}
	return y
}

// read fills in Needle content by looking up n.Id from NeedleMapper
func (v *Volume) ReadNeedleBlob(offset int64, size Size) ([]byte, error) {
	// A deletion marker is not a record length; reject it before taking the lock.
	if size.IsDeleted() {
		return nil, fmt.Errorf("invalid needle size %d", size)
	}

	v.dataFileAccessLock.RLock()
	defer v.dataFileAccessLock.RUnlock()

	if err := v.UnavailableError(); err != nil {
		return nil, err
	}

	if v.DataBackend == nil {
		return nil, v.noIndexError()
	}

	blob, err := needle.ReadNeedleBlob(v.DataBackend, offset, size, v.Version())
	v.checkReadWriteError(err)
	return blob, err
}

type VolumeFileScanner interface {
	VisitSuperBlock(super_block.SuperBlock) error
	ReadNeedleBody() bool
	VisitNeedle(n *needle.Needle, offset int64, needleHeader, needleBody []byte) error
}

// A scanner can require a readable body for particular records. Other scans
// may still use the header to recover or skip a record after a body read error.
type requiredNeedleBodyScanner interface {
	RequiresNeedleBody(n *needle.Needle, offset int64) bool
}

func ScanVolumeFile(dirname string, collection string, id needle.VolumeId,
	needleMapKind NeedleMapKind,
	volumeFileScanner VolumeFileScanner) (err error) {
	var v *Volume
	if v, err = loadVolumeWithoutIndex(dirname, collection, id, needleMapKind, needle.GetCurrentVersion()); err != nil {
		return fmt.Errorf("failed to load volume %d: %w", id, err)
	}
	if err = volumeFileScanner.VisitSuperBlock(v.SuperBlock); err != nil {
		return fmt.Errorf("failed to process volume %d super block: %w", id, err)
	}
	defer v.Close()

	version := v.Version()

	offset := int64(v.SuperBlock.BlockSize())

	return ScanVolumeFileFrom(version, v.DataBackend, offset, volumeFileScanner)
}

func ScanVolumeFileFrom(version needle.Version, datBackend backend.BackendStorageFile, offset int64, volumeFileScanner VolumeFileScanner) (err error) {
	n, nh, rest, e := needle.ReadNeedleHeader(datBackend, version, offset)
	if e != nil {
		if e == io.EOF {
			return nil
		}
		return fmt.Errorf("cannot read %s at offset %d: %w", datBackend.Name(), offset, e)
	}
	for n != nil {
		var needleBody []byte
		if volumeFileScanner.ReadNeedleBody() {
			// println("needle", n.Id.String(), "offset", offset, "size", n.Size, "rest", rest)
			if needleBody, err = n.ReadNeedleBody(datBackend, version, offset+NeedleHeaderSize, rest); err != nil {
				if s, ok := volumeFileScanner.(requiredNeedleBodyScanner); ok && s.RequiresNeedleBody(n, offset) {
					return fmt.Errorf("read needle %s body in %s at offset %d: %w", n.Id, datBackend.Name(), offset, err)
				}
				glog.V(0).Infof("cannot read needle head [%d, %d) body [%d, %d) body length %d: %v", offset, offset+NeedleHeaderSize, offset+NeedleHeaderSize, offset+NeedleHeaderSize+rest, rest, err)
			}
		}
		err := volumeFileScanner.VisitNeedle(n, offset, nh, needleBody)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			glog.V(0).Infof("visit needle error: %v", err)
			return fmt.Errorf("visit needle error: %w", err)
		}
		// A corrupt header can carry a size so negative that the record length
		// is zero or less; the scan cannot advance past it.
		recordSize := NeedleHeaderSize + rest
		if recordSize <= 0 {
			return fmt.Errorf("%s: needle header at offset %d has size %d, record length %d: %w", datBackend.Name(), offset, n.Size, recordSize, needle.ErrorCorrupted)
		}
		offset += recordSize
		glog.V(4).Infof("==> new entry offset %d", offset)
		if n, nh, rest, err = needle.ReadNeedleHeader(datBackend, version, offset); err != nil {
			if err == io.EOF {
				return nil
			}
			return fmt.Errorf("cannot read needle header at offset %d: %w", offset, err)
		}
		glog.V(4).Infof("new entry needle size:%d rest:%d", n.Size, rest)
	}
	return nil
}
