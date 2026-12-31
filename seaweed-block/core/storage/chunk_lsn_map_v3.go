package storage

// Impl-3 COW map. Pages and roots are immutable once written; their extents
// are reused only after no live root references them
// (chunk_map_extents_v3.go), so neither slot root nor a pending candidate can
// lose a dependency.
import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

const chunkMapEntryMemoryBytes = uint64(unsafe.Sizeof(chunkLSNEntryV3{}))
const mapEntryNodeMemoryBytes = uint64(unsafe.Sizeof(mapEntryNode{}))
const mapEntryBranchMemoryBytes = uint64(unsafe.Sizeof([mapEntryFanout]*mapEntryNode{}))

const mapPageDomainV3 = "swblock:chunk-map:page:v1\x00"
const mapRootDomainV3 = "swblock:chunk-map:root:v1\x00"

var ErrMapInvalid = errors.New("storage: v3 chunk map invalid")

type chunkLSNEntryV3 struct {
	LSN     uint64
	Unknown bool
	Local   *chunkLocalBits // immutable; nil means legacy coverage is unavailable
}
type mapPageRefV3 struct {
	Offset uint64
	Hash   [32]byte
}
type mapShapeV3 struct{ chunks, pages, raw, aligned uint64 }

func mapShapeForV3(d descriptorV3, cb uint64) (mapShapeV3, error) {
	var s mapShapeV3
	if d.BlockSize == 0 || d.VolumeSize == 0 || d.VolumeSize%uint64(d.BlockSize) != 0 || cb == 0 {
		return s, ErrMapInvalid
	}
	nb := d.VolumeSize / uint64(d.BlockSize)
	s.chunks = nb / cb
	if nb%cb != 0 {
		s.chunks++
	}
	if d.MapFormatID == mapFormatIDCoverage {
		width, err := coverageEntryBytes(cb)
		if err != nil || s.chunks > counterMaxV3/width {
			return s, ErrMapInvalid
		}
		size := s.chunks * width
		s.pages = size / coveragePagePayload
		if size%coveragePagePayload != 0 {
			s.pages++
		}
	} else {
		s.pages = s.chunks / 250
		if s.chunks%250 != 0 {
			s.pages++
		}
	}
	if s.pages == 0 || s.pages > (counterMaxV3-120)/40 {
		return s, ErrCounterExhausted
	}
	if d.MapFormatID == mapFormatIDCoverage {
		s.raw, s.aligned = 4096, 4096
		if !coverageShapeAdmitted(s, cb) {
			return s, ErrMapInvalid
		}
		return s, nil
	}
	s.raw = 120 + 40*s.pages
	if s.raw > uint64(math.MaxInt64)-4095 {
		return s, ErrCounterExhausted
	}
	s.aligned = (s.raw + 4095) &^ uint64(4095)
	if s.aligned > uint64(int(^uint(0)>>1)) {
		return s, ErrCounterExhausted
	}
	return s, nil
}
func mapZeroV3(b []byte) bool { return firstNonZero(b) < 0 }

func mapDigestV3(domain string, b []byte) [32]byte {
	h := sha256.New()
	h.Write([]byte(domain))
	h.Write(b)
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}
func encodeMapPageV3(d descriptorV3, g, index uint64, es []chunkLSNEntryV3) ([]byte, error) {
	if g > counterMaxV3 {
		return nil, ErrCounterExhausted
	}
	if g == 0 || len(es) == 0 || len(es) > 250 {
		return nil, ErrMapInvalid
	}
	b := make([]byte, 4096)
	copy(b, "CLM3")
	le := binary.LittleEndian
	le.PutUint16(b[4:], 1)
	copy(b[8:], d.UUID[:])
	copy(b[24:], d.MapLineage[:])
	le.PutUint64(b[40:], g)
	le.PutUint64(b[48:], index)
	le.PutUint32(b[56:], uint32(len(es)))
	for i, e := range es {
		if e.LSN > counterMaxV3 {
			return nil, ErrCounterExhausted
		}
		le.PutUint64(b[64+16*i:], e.LSN)
		if e.Unknown {
			b[72+16*i] = 1
		}
	}
	hash := mapDigestV3(mapPageDomainV3, b[:4064])
	copy(b[4064:], hash[:])
	return b, nil
}
func encodeMapRootV3(d descriptorV3, g, cb, C uint64, refs []mapPageRefV3) ([]byte, error) {
	s, e := mapShapeForV3(d, cb)
	if e != nil {
		return nil, e
	}
	if g > counterMaxV3 || C > counterMaxV3 {
		return nil, ErrCounterExhausted
	}
	if g == 0 || uint64(len(refs)) != s.pages {
		return nil, ErrMapInvalid
	}
	b := make([]byte, int(s.aligned))
	copy(b, "CLR3")
	le := binary.LittleEndian
	le.PutUint16(b[4:], uint16(d.MapFormatID))
	copy(b[8:], d.UUID[:])
	copy(b[24:], d.MapLineage[:])
	le.PutUint64(b[40:], g)
	le.PutUint64(b[48:], s.chunks)
	le.PutUint64(b[56:], cb)
	le.PutUint64(b[64:], C)
	le.PutUint64(b[72:], s.pages)
	le.PutUint64(b[80:], s.raw)
	for i, r := range refs {
		if r.Offset%4096 != 0 {
			return nil, ErrMapInvalid
		}
		off := 88 + 40*i
		le.PutUint64(b[off:], r.Offset)
		copy(b[off+8:], r.Hash[:])
	}
	h := mapDigestV3(mapRootDomainV3, b[:s.raw-32])
	copy(b[s.raw-32:], h[:])
	return b, nil
}
func mapReadAtV3(f *os.File, off, n, size uint64) ([]byte, error) {
	if off%4096 != 0 || off > size || n > size-off || off > math.MaxInt64 || n > uint64(int(^uint(0)>>1)) {
		return nil, ErrMapInvalid
	}
	b := make([]byte, int(n))
	if _, e := f.ReadAt(b, int64(off)); e != nil {
		return nil, e
	}
	return b, nil
}

// readChunkLSNMapV3 checks the descriptor tuple and every immutable dependency
// before returning any entries. No corrupt root is treated as an empty map.
func readChunkLSNMapV3(f *os.File, d descriptorV3, cb uint64) ([]chunkLSNEntryV3, []mapPageRefV3, error) {
	return readChunkLSNMapV3Progress(f, d, cb, nil)
}

func readChunkLSNMapV3Progress(f *os.File, d descriptorV3, cb uint64, progress *recoveryReporter, metadata ...*coverageMapMetadata) ([]chunkLSNEntryV3, []mapPageRefV3, error) {
	s, e := mapShapeForV3(d, cb)
	if e != nil {
		return nil, nil, e
	}
	if d.MapGeneration == 0 || d.MapGeneration > counterMaxV3 || d.MapCoveredCheckpoint > counterMaxV3 || d.UUID == [16]byte{} || d.MapLineage == [16]byte{} {
		return nil, nil, ErrMapInvalid
	}
	// Reject an impossible entry allocation before root allocation or file I/O.
	if s.chunks > uint64(int(^uint(0)>>1))/chunkMapEntryMemoryBytes {
		return nil, nil, ErrMapInvalid
	}
	info, e := f.Stat()
	if e != nil {
		return nil, nil, e
	}
	if info.Size() < 0 {
		return nil, nil, ErrMapInvalid
	}
	size := uint64(info.Size())
	b, e := mapReadAtV3(f, d.MapRootLocator, s.aligned, size)
	if e != nil {
		return nil, nil, e
	}
	le := binary.LittleEndian
	if string(b[:4]) != "CLR3" || le.Uint16(b[4:]) != uint16(d.MapFormatID) || le.Uint16(b[6:]) != mapRootLevelV3(d, s.pages) || !bytes.Equal(b[8:24], d.UUID[:]) || !bytes.Equal(b[24:40], d.MapLineage[:]) || le.Uint64(b[40:]) != d.MapGeneration || d.MapGeneration == 0 || le.Uint64(b[48:]) != s.chunks || le.Uint64(b[56:]) != cb || le.Uint64(b[64:]) != d.MapCoveredCheckpoint || le.Uint64(b[72:]) != s.pages || le.Uint64(b[80:]) != s.raw || (d.MapFormatID != mapFormatIDV1 && d.MapFormatID != mapFormatIDCoverage) {
		return nil, nil, ErrMapInvalid
	}
	hash := mapDigestV3(mapRootDomainV3, b[:s.raw-32])
	if hash != d.MapRootHash || !bytes.Equal(hash[:], b[s.raw-32:s.raw]) || !mapZeroV3(b[s.raw:]) {
		return nil, nil, ErrMapInvalid
	}
	// Root is file-bounded before page and entry allocations; every page needs
	// 4096 distinct bytes. Reject impossible geometry before allocating entries.
	if d.MapFormatID != mapFormatIDCoverage && s.pages > size/4096 {
		return nil, nil, ErrMapInvalid
	}
	if d.MapFormatID == mapFormatIDCoverage {
		if len(metadata) != 0 {
			metadata[0].zeroPosition = le.Uint64(b[88:])
		}
		return readCoverageMapPagesV3(f, d, cb, s, b, size, progress)
	}
	entries := make([]chunkLSNEntryV3, 0, int(s.chunks))
	refs := make([]mapPageRefV3, 0, int(s.pages))
	seen := make(map[uint64]bool)
	for j := uint64(0); j < s.pages; j++ {
		pos := 88 + 40*j
		r := mapPageRefV3{Offset: le.Uint64(b[pos:])}
		copy(r.Hash[:], b[pos+8:pos+40])
		if seen[r.Offset] || (r.Offset < d.MapRootLocator+s.aligned && r.Offset+4096 > d.MapRootLocator) {
			return nil, nil, ErrMapInvalid
		}
		seen[r.Offset] = true
		p, e := mapReadAtV3(f, r.Offset, 4096, size)
		if e != nil {
			return nil, nil, e
		}
		count := min(uint64(250), s.chunks-j*250)
		pg := le.Uint64(p[40:])
		ph := mapDigestV3(mapPageDomainV3, p[:4064])
		if string(p[:4]) != "CLM3" || le.Uint16(p[4:]) != 1 || le.Uint16(p[6:]) != 0 || !bytes.Equal(p[8:24], d.UUID[:]) || !bytes.Equal(p[24:40], d.MapLineage[:]) || pg == 0 || pg > d.MapGeneration || le.Uint64(p[48:]) != j || uint64(le.Uint32(p[56:])) != count || !mapZeroV3(p[60:64]) || ph != r.Hash || !bytes.Equal(ph[:], p[4064:]) || !mapZeroV3(p[64+16*count:4064]) {
			return nil, nil, ErrMapInvalid
		}
		for i := uint64(0); i < count; i++ {
			q := p[64+16*i : 80+16*i]
			lsn := le.Uint64(q)
			if lsn > counterMaxV3 || q[8]&^byte(1) != 0 || !mapZeroV3(q[9:]) {
				return nil, nil, ErrMapInvalid
			}
			entries = append(entries, chunkLSNEntryV3{LSN: lsn, Unknown: q[8] == 1})
		}
		refs = append(refs, r)
		if progress != nil {
			progress.advance(count)
		}
	}
	return entries, refs, nil
}

type chunkMapCandidateV3 struct {
	owner                           *chunkLSNMapV3
	generation, covered, rootOffset uint64
	hash                            [32]byte
	refs                            mapRefSnapshot
	entries                         mapEntrySnapshot
	phases                          MapCheckpointPhases
	format                          uint32
	zeroPosition                    uint64
	volumeSize                      uint64 // of the volume it maps: Grow's candidate has the new one
}

func (c *chunkMapCandidateV3) descriptor(d descriptorV3) descriptorV3 {
	d.MapFormatID = c.formatID()
	d.MapGeneration = c.generation
	d.MapCoveredCheckpoint = c.covered
	d.MapRootLocator = c.rootOffset
	d.MapRootHash = c.hash
	return d
}

type chunkLSNMapV3 struct {
	steps            *checkpointSteps // the store's checkpoint step timing (nil: none)
	lastCheckpoint   atomic.Pointer[MapCheckpointPhases]
	mu               sync.Mutex
	fd               *os.File
	identity         descriptorV3
	chunkBlocks      uint64
	failed           error
	lastGeneration   uint64
	writeAt          func([]byte, int64) (int, error)
	syncFile         func() error
	syncDirectory    func() error
	latchPersistence func(error)
	// testBeforeLiveSnapshot runs in prepareLockedV3 just before the live-set
	// snapshot (tests only: a publication landing there).
	testBeforeLiveSnapshot func()
	// liveMu guards live (chunk_map_extents_v3.go); never held across I/O.
	liveMu sync.Mutex
	live   chunkMapLiveV3
}

func (m *chunkLSNMapV3) initLiveV3() {
	m.live.roots = map[mapRootKeyV3]mapRootExtentsV3{}
	m.live.inflight = map[mapRootKeyV3]bool{}
	m.live.pins = newMapExtentPins()
}

func createChunkLSNMapV3(path string, d descriptorV3, cb uint64) (*chunkLSNMapV3, error) {
	if _, e := mapShapeForV3(d, cb); e != nil {
		return nil, e
	}
	if d.UUID == [16]byte{} || d.MapLineage == [16]byte{} {
		return nil, ErrMapInvalid
	}
	f, e := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if e != nil {
		return nil, e
	}
	m := &chunkLSNMapV3{fd: f, identity: d, chunkBlocks: cb}
	m.initLiveV3()
	m.writeAt = f.WriteAt
	m.syncFile = f.Sync
	m.syncDirectory = func() error { return syncDir(filepath.Dir(path)) }
	if e = m.syncFile(); e == nil {
		e = m.syncDirectory()
	}
	if e != nil {
		f.Close()
		return nil, e
	}
	return m, nil
}

// Open validates the selected generation before permitting any append. The
// caller must also validate the fallback descriptor before serving/retiring.
func openChunkLSNMapV3(path string, d descriptorV3, cb uint64) (*chunkLSNMapV3, *chunkMapCandidateV3, error) {
	return openChunkLSNMapV3Progress(path, d, cb, nil)
}

func openChunkLSNMapV3Progress(path string, d descriptorV3, cb uint64, progress *recoveryReporter) (*chunkLSNMapV3, *chunkMapCandidateV3, error) {
	f, e := os.OpenFile(path, os.O_RDWR, 0)
	if e != nil {
		return nil, nil, e
	}
	var metadata coverageMapMetadata
	es, refs, e := readChunkLSNMapV3Progress(f, d, cb, progress, &metadata)
	if e != nil {
		return nil, nil, errors.Join(e, f.Close())
	}
	m := &chunkLSNMapV3{fd: f, identity: d, chunkBlocks: cb, lastGeneration: d.MapGeneration}
	m.initLiveV3()
	m.writeAt = f.WriteAt
	if s, e := mapShapeForV3(d, cb); e == nil {
		m.registerRootV3(d.MapGeneration, d.MapRootLocator, s.aligned, refs)
	}
	if info, e := f.Stat(); e == nil && info.Size() > 0 {
		m.live.fileBytes.Store(uint64(info.Size()))
		m.live.pins.syncFileSize(uint64(info.Size()))
	}
	m.syncFile = f.Sync
	m.syncDirectory = func() error { return syncDir(filepath.Dir(path)) }
	selectedRefs := m.live.roots[mapRootKeyV3{d.MapRootLocator, d.MapGeneration}].refs
	c := &chunkMapCandidateV3{owner: m, generation: d.MapGeneration, covered: d.MapCoveredCheckpoint, rootOffset: d.MapRootLocator, hash: d.MapRootHash, format: d.MapFormatID, zeroPosition: metadata.zeroPosition, volumeSize: d.VolumeSize, refs: selectedRefs, entries: snapshotMapEntries(es, mapEntrySnapshot{})}
	return m, c, nil
}

// Prepare persists pages -> page fsync -> root -> root fsync -> directory fsync.
// It returns a pinned tuple, never a descriptor publication or reuse authority.
// Preflight and Stat errors do not latch. Once the append transaction starts,
// an error latches and refuses subsequent persistence I/O until reopen.
// New pages and the root go into extents no live root references
// (chunk_map_extents_v3.go); the candidate stays live until a publication
// names it or supersedes it.
func (m *chunkLSNMapV3) Prepare(g, C uint64, entries []chunkLSNEntryV3, prior *chunkMapCandidateV3) (out *chunkMapCandidateV3, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.prepareLockedV3(g, C, entries, prior)
}

// Generation reservation and persistence share the existing sidecar mutex.
// Concurrent preparers cannot select the same generation; no new lock or
// scheduler is introduced. A candidate known never to reach a slot is
// released (abandonCandidateV3); an uncertain one stays pinned until reopen.
func (m *chunkLSNMapV3) prepareNextV3(C uint64, entries []chunkLSNEntryV3, prior *chunkMapCandidateV3) (*chunkMapCandidateV3, error) {
	return m.prepareNextEntriesV3(C, flatMapEntries(entries), prior)
}
func (m *chunkLSNMapV3) prepareNextEntriesV3(C uint64, entries mapEntrySource, prior *chunkMapCandidateV3, formats ...coverageMapPreparation) (*chunkMapCandidateV3, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failed != nil {
		return nil, m.failed
	}
	if m.lastGeneration >= counterMaxV3 {
		return nil, ErrCounterExhausted
	}
	return m.prepareEntriesLockedV3(m.lastGeneration+1, C, entries, prior, formats...)
}
func (m *chunkLSNMapV3) prepareLockedV3(g, C uint64, entries []chunkLSNEntryV3, prior *chunkMapCandidateV3, formats ...coverageMapPreparation) (out *chunkMapCandidateV3, err error) {
	return m.prepareEntriesLockedV3(g, C, flatMapEntries(entries), prior, formats...)
}
func (m *chunkLSNMapV3) prepareEntriesLockedV3(g, C uint64, entries mapEntrySource, prior *chunkMapCandidateV3, formats ...coverageMapPreparation) (out *chunkMapCandidateV3, err error) {
	started := time.Now()
	phases := MapCheckpointPhases{}
	defer func() {
		phases.PrepareNs = time.Since(started).Nanoseconds()
		if out != nil {
			out.phases = phases
		}
		m.recordCheckpointPhases(phases, err)
	}()

	if m.failed != nil {
		return nil, m.failed
	}
	identity := m.identity
	zeroPosition := uint64(0)
	if prior != nil {
		identity.MapFormatID = prior.formatID()
		identity.VolumeSize = prior.volumeSize
		zeroPosition = prior.zeroPosition
	}
	if len(formats) != 0 {
		identity.MapFormatID = formats[0].format
		zeroPosition = formats[0].zeroPosition
		if n := formats[0].volumeSize; n != 0 {
			identity.VolumeSize = n
		}
	}
	s, e := mapShapeForV3(identity, m.chunkBlocks)
	if e != nil {
		return nil, e
	}
	if g > counterMaxV3 || C > counterMaxV3 {
		return nil, ErrCounterExhausted
	}
	if uint64(entries.len()) != s.chunks || g == 0 || g <= m.lastGeneration {
		return nil, ErrMapInvalid
	}
	if prior != nil && (prior.owner != m || prior.generation >= g) {
		return nil, ErrMapInvalid
	}
	previous := mapEntrySnapshot{}
	if prior != nil {
		previous = prior.entries
	}
	// Untrusted flat inputs validate every entry. An immutable snapshot only
	// validates pages that differ from its already validated prior.
	if err := entries.validate(previous); err != nil {
		return nil, err
	}
	info, e := m.fd.Stat()
	if e != nil {
		return nil, e
	}
	if info.Size() < 0 {
		return nil, ErrMapInvalid
	}
	fileBytes := uint64(info.Size())
	if fileBytes > math.MaxInt64-4095 {
		return nil, ErrCounterExhausted
	}
	// Reuse requires a live selected prior in the same liveMu section as
	// acquiring its pin. Coverage allocation keeps that prior pinned while
	// reserving fresh pages; both slots and every kept/uncertain candidate
	// retain their own pins. The bounded legacy path snapshots its live set.
	if h := m.testBeforeLiveSnapshot; h != nil {
		h()
	}
	var reservation *coverageExtentReservation
	var used []uint64
	var liveBytes, keep uint64
	var priorLive bool
	if identity.MapFormatID == mapFormatIDCoverage {
		reservation, liveBytes, keep, priorLive = m.reserveCoverageV3(prior, fileBytes)
		if reservation != nil {
			defer reservation.release()
		}
	} else {
		live, ok := m.liveSnapshotWithPriorV3(prior)
		priorLive = ok
		used, liveBytes = usedPagesV3(live)
		if len(used) > 0 {
			keep = (used[len(used)-1] + 1) * 4096
		}
	}
	if !priorLive {
		m.live.priorRefused.Add(1)
		return nil, mapCoverageRefusal("prior_released")
	}
	// A write that gets no room is no fault: nothing names the new pages yet, and
	// the prior root is untouched. This checkpoint is given up and tried again. A
	// sync that fails is one, whatever its error.
	noRoom := false
	defer func() {
		if err != nil && !noRoom {
			m.failed = err
			if m.latchPersistence != nil {
				m.latchPersistence(err)
			}
		}
	}()
	// Bounded file: truncate the free tail once the file exceeds 4 x the
	// live bytes. Nothing at or below the highest live page is touched, so
	// a root the fallback slot names stays readable.
	if liveBytes > 0 && fileBytes > 4*liveBytes {
		if keep < fileBytes {
			if e := m.fd.Truncate(int64(keep)); e != nil {
				return nil, e
			}
			fileBytes = keep
			if reservation != nil {
				reservation.truncated(keep)
			} else {
				m.liveMu.Lock()
				m.live.pins.syncFileSize(keep)
				m.liveMu.Unlock()
			}
			m.live.fileBytes.Store(keep) // the file is shorter even if the fsync fails
			m.live.truncations.Add(1)
			if e := m.timedSync(); e != nil {
				return nil, e
			}
		}
	}
	var alloc *extentAllocatorV3
	if reservation == nil {
		alloc = newExtentAllocatorV3(used, fileBytes)
	}
	write := func(b []byte) (uint64, error) {
		phases.WrittenPages += uint64((len(b) + 4095) / 4096)
		var at uint64
		if reservation != nil {
			at = reservation.alloc(uint64(len(b)))
		} else {
			at = alloc.alloc(uint64(len(b)+4095) / 4096)
		}
		if uint64(len(b)) > math.MaxInt64-at {
			return 0, ErrCounterExhausted
		}
		endWrite := m.steps.enter(ckptMapWrite)
		n, e := m.writeAt(b, int64(at))
		endWrite(n)
		if end := at + uint64(n); end > m.live.fileBytes.Load() {
			m.live.fileBytes.Store(end) // also on a failed or short write
		}
		if e == nil && n != len(b) {
			e = io.ErrShortWrite
		}
		if e != nil {
			noRoom = IsNoSpace(e)
			return 0, e
		}
		return at, nil
	}
	currentEntries := entries.snapshot(previous)
	refCount := int(s.pages)
	if identity.MapFormatID == mapFormatIDCoverage {
		refCount = coverageRefCount(s.pages)
	}
	refs := emptyMapRefs(refCount)
	canReuse := prior != nil && prior.formatID() == identity.MapFormatID && prior.refs.len() == refCount && prior.entries.len() == entries.len() && prior.zeroPosition == zeroPosition
	changed := make(map[uint64]bool)
	if canReuse {
		refs = prior.refs
		currentEntries.changedRanges(previous, func(start, end int) {
			phases.ComparedEntryPages++
			for i := start; i < end; i++ {
				if currentEntries.at(i) == previous.at(i) {
					continue
				}
				if identity.MapFormatID == mapFormatIDCoverage {
					width, _ := coverageEntryBytes(m.chunkBlocks)
					for page := uint64(i) * width / coveragePagePayload; page <= (uint64(i+1)*width-1)/coveragePagePayload; page++ {
						changed[page] = true
					}
				} else {
					changed[uint64(i)/250] = true
				}
			}
		})
	} else {
		phases.ComparedEntryPages = uint64((entries.len() + mapEntryLeafSize - 1) / mapEntryLeafSize)
		for j := uint64(0); j < s.pages; j++ {
			changed[j] = true
		}
	}
	pageIndexes := make([]uint64, 0, len(changed))
	for j := range changed {
		pageIndexes = append(pageIndexes, j)
	}
	slices.Sort(pageIndexes)
	for _, j := range pageIndexes {
		start, end := mapPageEntrySpanV3(identity, m.chunkBlocks, j, s.chunks)
		var p []byte
		var e error
		if identity.MapFormatID == mapFormatIDCoverage {
			p, e = encodeCoverageMapPageSourceV3(identity, g, j, m.chunkBlocks, entries, zeroPosition)
		} else {
			if flat, ok := entries.(flatMapEntries); ok {
				p, e = encodeMapPageV3(identity, g, j, flat[start:end])
			} else {
				values := make([]chunkLSNEntryV3, end-start)
				entries.copyInto(values, int(start))
				p, e = encodeMapPageV3(identity, g, j, values)
			}
		}
		if e != nil {
			return nil, e
		}
		if identity.MapFormatID == mapFormatIDCoverage && p == nil {
			refs = refs.with(int(j), mapPageRefV3{})
			continue
		}
		at, e := write(p)
		if e != nil {
			return nil, e
		}
		refs = refs.with(int(j), mapPageRefV3{Offset: at, Hash: mapDigestV3(mapPageDomainV3, p[:4064])})
	}
	if e = m.timedSync(); e != nil {
		return nil, e
	}
	var root []byte
	if identity.MapFormatID == mapFormatIDCoverage {
		root, refs, e = encodeChangedCoverageRootV3(identity, g, m.chunkBlocks, C, zeroPosition, s, refs, changed, write)
	} else {
		root, e = encodeMapRootV3(identity, g, m.chunkBlocks, C, refs.all())
	}
	if e != nil {
		return nil, e
	}
	at, e := write(root)
	if e != nil {
		return nil, e
	}
	if e = m.timedSync(); e != nil {
		return nil, e
	}
	if e = m.syncDirectory(); e != nil {
		return nil, e
	}
	m.lastGeneration = g
	out = &chunkMapCandidateV3{owner: m, generation: g, covered: C, rootOffset: at, hash: mapDigestV3(mapRootDomainV3, root[:s.raw-32]), format: identity.MapFormatID, zeroPosition: zeroPosition, volumeSize: identity.VolumeSize, refs: refs, entries: currentEntries}
	// The candidate is live (in flight) until a publication names it or
	// supersedes it.
	x := mapRootExtentsV3{rootOff: at, rootLen: s.aligned, refs: refs}
	m.liveMu.Lock()
	k := mapRootKeyV3{at, g}
	m.addRootV3(k, x)
	m.live.inflight[k] = true
	m.liveMu.Unlock()
	if alloc != nil {
		finalBytes := max(alloc.end*4096, fileBytes)
		m.live.fileBytes.Store(finalBytes)
		// A later coverage upgrade uses the same file and incremental allocator.
		// Legacy growth and tail truncation cannot leave its append frontier stale.
		m.liveMu.Lock()
		m.live.pins.syncFileSize(finalBytes)
		m.liveMu.Unlock()
	}
	return out, nil
}
func (m *chunkLSNMapV3) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failed = fmt.Errorf("%w: closed", ErrMapInvalid)
	return m.fd.Close()
}

// timedSync is the map file's fsync on the checkpoint path, timed as the
// checkpoint's map_fsync step.
func (m *chunkLSNMapV3) timedSync() error {
	end := m.steps.enter(ckptMapFsync)
	err := m.syncFile()
	end(0)
	return err
}
