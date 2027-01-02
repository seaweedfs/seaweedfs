package storage

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"os"
	"slices"
)

const coveragePagePayload uint64 = 4000

// Admission for the current eager runtime, not a disk-format limit. Count the
// logical bitmap and entry/reference tables before allocating any of them.
// A later paged runtime can lift this without another on-disk format change.
const coverageShapeBudget uint64 = 1 << 30

func coverageShapeAdmitted(shape mapShapeV3, cb uint64) bool {
	remaining := coverageShapeBudget
	take := func(count, width uint64) bool {
		if width == 0 || count > remaining/width {
			return false
		}
		remaining -= count * width
		return true
	}
	if cb > counterMaxV3-63 || !take(shape.chunks, ((cb+63)/64)*8) || !take(shape.chunks, chunkMapEntryMemoryBytes) || !take(shape.chunks, chunkMapEntryMemoryBytes) {
		return false
	}
	// The flat live vector and COW leaf backing entries are both charged above.
	// Candidate entry values also have immutable leaf headers and bounded-fanout
	// branch arrays in addition to the entry storage accounted above.
	entryPages := (shape.chunks + mapEntryLeafSize - 1) / mapEntryLeafSize
	if !take(entryPages, mapEntryNodeMemoryBytes) {
		return false
	}
	for entryPages > 1 {
		entryPages = (entryPages + mapEntryFanout - 1) / mapEntryFanout
		if !take(entryPages, mapEntryNodeMemoryBytes+mapEntryBranchMemoryBytes) {
			return false
		}
	}
	// Reference-tree nodes and the bounded allocator's page/node maps and
	// indexed heaps are rebuildable runtime metadata, not disk-format bytes.
	refs := uint64(coverageRefCount(shape.pages))
	if !take(refs, 320) {
		return false
	}
	refNodes := (refs + mapRefFanout - 1) / mapRefFanout
	for {
		if !take(refNodes, 64) {
			return false
		}
		if refNodes <= 1 {
			break
		}
		refNodes = (refNodes + mapRefFanout - 1) / mapRefFanout
	}
	for nodes := shape.pages; ; nodes = (nodes + coverageTreeFanout - 1) / coverageTreeFanout {
		if !take(nodes, 40) {
			return false
		}
		if nodes <= coverageTreeFanout {
			return true
		}
	}
}

type coverageMapMetadata struct{ zeroPosition uint64 }
type coverageMapPreparation struct {
	format       uint32
	zeroPosition uint64
	volumeSize   uint64 // 0: the prior's
}

func isCoverageZeroRef(r mapPageRefV3) bool { return r.Offset == 0 && r.Hash == ([32]byte{}) }
func defaultCoverageByte(offset, position uint64) byte {
	if offset < 8 {
		return byte(position >> (8 * offset))
	}
	if offset == 8 {
		return 1
	}
	return 0
}

// Immutable values are shared by live state and COW candidates. None and all
// need no bit allocation; only partial chunks carry words.
type chunkLocalBits struct {
	blocks uint64
	all    bool
	words  []uint64
}

var noChunkLocalBits = &chunkLocalBits{}

func (b *chunkLocalBits) has(block uint64) bool {
	if b == nil || block >= b.blocks {
		return false
	}
	if b.all {
		return true
	}
	return block/64 < uint64(len(b.words)) && b.words[block/64]&(uint64(1)<<(block%64)) != 0
}
func (b *chunkLocalBits) count() uint64 {
	if b.all {
		return b.blocks
	}
	var n uint64
	for _, w := range b.words {
		n += uint64(bits.OnesCount64(w))
	}
	return n
}
func (b *chunkLocalBits) mark(block, blocks uint64) *chunkLocalBits {
	if b.has(block) {
		return b
	}
	next := &chunkLocalBits{blocks: blocks, words: make([]uint64, (blocks+63)/64)}
	copy(next.words, b.words)
	next.words[block/64] |= uint64(1) << (block % 64)
	if next.count() == blocks {
		return &chunkLocalBits{blocks: blocks, all: true}
	}
	return next
}
func coverageEntryBytes(cb uint64) (uint64, error) {
	if cb == 0 || cb > counterMaxV3-7 {
		return 0, ErrMapInvalid
	}
	return 16 + (cb+7)/8, nil
}
func (c *chunkMapCandidateV3) formatID() uint32 {
	if c.format == 0 {
		return mapFormatIDV1
	}
	return c.format
}
func mapPageEntrySpanV3(d descriptorV3, cb, page, chunks uint64) (uint64, uint64) {
	if d.MapFormatID != mapFormatIDCoverage {
		start := page * 250
		return start, min(start+250, chunks)
	}
	width, _ := coverageEntryBytes(cb)
	start := page * coveragePagePayload / width
	end := ((page+1)*coveragePagePayload + width - 1) / width
	return start, min(end, chunks)
}
func coverageByte(e chunkLSNEntryV3, offset uint64) byte {
	if offset < 8 {
		return byte(e.LSN >> (8 * offset))
	}
	if offset == 8 && e.Unknown {
		return 1
	}
	if offset < 16 {
		return 0
	}
	var out byte
	for bit := uint64(0); bit < 8; bit++ {
		if e.Local.has((offset-16)*8 + bit) {
			out |= 1 << bit
		}
	}
	return out
}
func encodeCoverageMapPageV3(d descriptorV3, g, page, cb uint64, entries []chunkLSNEntryV3, zeroPosition uint64) ([]byte, error) {
	return encodeCoverageMapPageSourceV3(d, g, page, cb, flatMapEntries(entries), zeroPosition)
}
func encodeCoverageMapPageSourceV3(d descriptorV3, g, page, cb uint64, entries mapEntrySource, zeroPosition uint64) ([]byte, error) {
	shape, err := mapShapeForV3(d, cb)
	if err != nil || g == 0 || g > counterMaxV3 || page >= shape.pages || uint64(entries.len()) != shape.chunks {
		return nil, ErrMapInvalid
	}
	width, _ := coverageEntryBytes(cb)
	start, end := page*coveragePagePayload, min((page+1)*coveragePagePayload, shape.chunks*width)
	b := make([]byte, 4096)
	copy(b, "CLM3")
	le := binary.LittleEndian
	le.PutUint16(b[4:], uint16(mapFormatIDCoverage))
	copy(b[8:], d.UUID[:])
	copy(b[24:], d.MapLineage[:])
	le.PutUint64(b[40:], g)
	le.PutUint64(b[48:], page)
	le.PutUint32(b[56:], uint32(end-start))
	zero := true
	for at := start; at < end; at++ {
		e := entries.at(int(at / width))
		if e.Local == nil {
			return nil, ErrChunkCoverageUnavailable
		}
		b[64+at-start] = coverageByte(e, at%width)
		if b[64+at-start] != defaultCoverageByte(at%width, zeroPosition) {
			zero = false
		}
	}
	if zero {
		return nil, nil
	}
	hash := mapDigestV3(mapPageDomainV3, b[:4064])
	copy(b[4064:], hash[:])
	return b, nil
}
func readCoverageMapPagesV3(f *os.File, d descriptorV3, cb uint64, shape mapShapeV3, root []byte, size uint64, progress *recoveryReporter) ([]chunkLSNEntryV3, []mapPageRefV3, error) {
	le := binary.LittleEndian
	if le.Uint64(root[88:]) > counterMaxV3 {
		return nil, nil, ErrMapInvalid
	}
	entries := make([]chunkLSNEntryV3, shape.chunks)
	refs, err := coverageTreeRefsV3(f, d, shape, root, size)
	if err != nil {
		return nil, nil, err
	}
	seen := map[uint64]bool{}
	for _, r := range refs[shape.pages:] {
		if !isCoverageZeroRef(r) {
			seen[r.Offset] = true
		}
	}
	width, _ := coverageEntryBytes(cb)
	for page := uint64(0); page < shape.pages; page++ {
		r := refs[page]
		start, end := page*coveragePagePayload, min((page+1)*coveragePagePayload, shape.chunks*width)
		var p []byte
		if !isCoverageZeroRef(r) {
			if seen[r.Offset] || (r.Offset < d.MapRootLocator+shape.aligned && r.Offset+4096 > d.MapRootLocator) {
				return nil, nil, ErrMapInvalid
			}
			seen[r.Offset] = true
			var err error
			p, err = mapReadAtV3(f, r.Offset, 4096, size)
			if err != nil {
				return nil, nil, err
			}
			hash := mapDigestV3(mapPageDomainV3, p[:4064])
			pg := le.Uint64(p[40:])
			if string(p[:4]) != "CLM3" || le.Uint16(p[4:]) != uint16(mapFormatIDCoverage) || le.Uint16(p[6:]) != 0 || !bytes.Equal(p[8:24], d.UUID[:]) || !bytes.Equal(p[24:40], d.MapLineage[:]) || pg == 0 || pg > d.MapGeneration || le.Uint64(p[48:]) != page || uint64(le.Uint32(p[56:])) != end-start || !mapZeroV3(p[60:64]) || hash != r.Hash || !bytes.Equal(hash[:], p[4064:]) || !mapZeroV3(p[64+end-start:4064]) {
				return nil, nil, ErrMapInvalid
			}
		}
		for at := start; at < end; at++ {
			e := &entries[at/width]
			offset := at % width
			value := defaultCoverageByte(offset, le.Uint64(root[88:]))
			if p != nil {
				value = p[64+at-start]
			}
			switch {
			case offset < 8:
				e.LSN |= uint64(value) << (8 * offset)
			case offset == 8:
				if value > 1 {
					return nil, nil, ErrMapInvalid
				}
				e.Unknown = value == 1
			case offset < 16:
				if value != 0 {
					return nil, nil, ErrMapInvalid
				}
			case value != 0:
				actual := min(cb, d.VolumeSize/uint64(d.BlockSize)-(at/width)*cb)
				if e.Local == nil {
					e.Local = &chunkLocalBits{blocks: actual, words: make([]uint64, (cb+63)/64)}
				}
				bit := (offset - 16) * 8
				e.Local.words[bit/64] |= uint64(value) << (bit % 64)
			}
		}
	}
	for i := range entries {
		e := &entries[i]
		if e.LSN > counterMaxV3 {
			return nil, nil, ErrMapInvalid
		}
		if e.Local == nil {
			e.Local = noChunkLocalBits
			progress.advance(1)
			continue
		}
		for bit := e.Local.blocks; bit < cb; bit++ {
			if e.Local.words[bit/64]&(uint64(1)<<(bit%64)) != 0 {
				return nil, nil, ErrMapInvalid
			}
		}
		// The last byte's padding is not an addressable block either.
		for bit := cb; bit < ((cb+7)/8)*8; bit++ {
			if e.Local.words[bit/64]&(uint64(1)<<(bit%64)) != 0 {
				return nil, nil, ErrMapInvalid
			}
		}
		if e.Local.count() == e.Local.blocks {
			e.Local = &chunkLocalBits{blocks: e.Local.blocks, all: true}
		}
		progress.advance(1)
	}
	return entries, refs, nil
}

const coverageTreeFanout uint64 = 96
const coverageIndexDomain = "swblock:chunk-map:index:v2\x00"

func coverageTreeHeight(pages uint64) uint16 {
	var height uint16
	for pages > coverageTreeFanout {
		pages = (pages + coverageTreeFanout - 1) / coverageTreeFanout
		height++
	}
	return height
}
func coverageTreeSpan(level uint16) uint64 {
	span := uint64(1)
	for level > 0 {
		span *= coverageTreeFanout
		level--
	}
	return span
}
func mapRootLevelV3(d descriptorV3, pages uint64) uint16 {
	if d.MapFormatID == mapFormatIDCoverage {
		return coverageTreeHeight(pages)
	}
	return 0
}

// The coverage format has a fixed 4-KiB root and bounded-fanout index pages.
// Keeping this structure in the first upgrade permits later lazy caches and
// proportional publication without another disk-format change.
func encodeCoverageTreeRootV3(d descriptorV3, g, cb, C uint64, leaves []mapPageRefV3, prior *chunkMapCandidateV3, zeroPosition uint64, write func([]byte) (uint64, error)) ([]byte, []mapPageRefV3, error) {
	shape, err := mapShapeForV3(d, cb)
	if err != nil || uint64(len(leaves)) != shape.pages {
		return nil, nil, ErrMapInvalid
	}
	all := append([]mapPageRefV3(nil), leaves...)
	current := leaves
	oldStart, oldEnd := 0, len(leaves)
	var level uint16
	for uint64(len(current)) > coverageTreeFanout {
		parents := make([]mapPageRefV3, 0, (uint64(len(current))+coverageTreeFanout-1)/coverageTreeFanout)
		oldParentStart := oldEnd
		for start := uint64(0); start < uint64(len(current)); start += coverageTreeFanout {
			end := min(start+coverageTreeFanout, uint64(len(current)))
			oldIndex := oldParentStart + int(start/coverageTreeFanout)
			same := prior != nil && prior.formatID() == mapFormatIDCoverage && oldIndex < prior.refs.len() && oldStart+int(end) <= prior.refs.len() && slices.Equal(current[start:end], prior.refs.rangeValues(oldStart+int(start), oldStart+int(end)))
			zero := true
			for _, r := range current[start:end] {
				if !isCoverageZeroRef(r) {
					zero = false
					break
				}
			}
			if zero {
				parents = append(parents, mapPageRefV3{})
				continue
			}
			if same {
				parents = append(parents, prior.refs.at(oldIndex))
				continue
			}
			b := make([]byte, 4096)
			copy(b, "CLI3")
			le := binary.LittleEndian
			le.PutUint16(b[4:], uint16(mapFormatIDCoverage))
			le.PutUint16(b[6:], level)
			copy(b[8:], d.UUID[:])
			copy(b[24:], d.MapLineage[:])
			le.PutUint64(b[40:], g)
			le.PutUint64(b[48:], start*coverageTreeSpan(level))
			le.PutUint32(b[56:], uint32(end-start))
			for i, r := range current[start:end] {
				at := 64 + 40*i
				le.PutUint64(b[at:], r.Offset)
				copy(b[at+8:], r.Hash[:])
			}
			hash := mapDigestV3(coverageIndexDomain, b[:4064])
			copy(b[4064:], hash[:])
			offset, err := write(b)
			if err != nil {
				return nil, nil, err
			}
			parents = append(parents, mapPageRefV3{Offset: offset, Hash: hash})
		}
		all = append(all, parents...)
		oldStart, oldEnd = oldEnd, oldEnd+len(parents)
		current = parents
		level++
	}
	return encodeCoverageRootBytesV3(d, g, cb, C, zeroPosition, shape, current, level), all, nil
}

func encodeCoverageRootBytesV3(d descriptorV3, g, cb, C, zeroPosition uint64, shape mapShapeV3, current []mapPageRefV3, level uint16) []byte {
	b := make([]byte, 4096)
	copy(b, "CLR3")
	le := binary.LittleEndian
	le.PutUint16(b[4:], uint16(mapFormatIDCoverage))
	le.PutUint16(b[6:], level)
	copy(b[8:], d.UUID[:])
	copy(b[24:], d.MapLineage[:])
	le.PutUint64(b[40:], g)
	le.PutUint64(b[48:], shape.chunks)
	le.PutUint64(b[56:], cb)
	le.PutUint64(b[64:], C)
	le.PutUint64(b[72:], shape.pages)
	le.PutUint64(b[80:], shape.raw)
	le.PutUint64(b[88:], zeroPosition)
	for i, r := range current {
		at := 96 + 40*i
		le.PutUint64(b[at:], r.Offset)
		copy(b[at+8:], r.Hash[:])
	}
	hash := mapDigestV3(mapRootDomainV3, b[:4064])
	copy(b[4064:], hash[:])
	return b
}

func coverageTreeRefsV3(f *os.File, d descriptorV3, shape mapShapeV3, root []byte, size uint64) ([]mapPageRefV3, error) {
	if shape.pages > uint64(int(^uint(0)>>1))/40 {
		return nil, ErrMapInvalid
	}
	leaves := make([]mapPageRefV3, shape.pages)
	height := coverageTreeHeight(shape.pages)
	indexes := make([][]mapPageRefV3, height)
	for level := uint16(0); level < height; level++ {
		span := coverageTreeSpan(level + 1)
		indexes[level] = make([]mapPageRefV3, (shape.pages+span-1)/span)
	}
	seen := map[uint64]bool{d.MapRootLocator: true}
	le := binary.LittleEndian
	var walk func(mapPageRefV3, uint16, uint64) error
	walk = func(ref mapPageRefV3, remaining uint16, first uint64) error {
		if isCoverageZeroRef(ref) {
			return nil
		}
		if remaining == 0 {
			leaves[first] = ref
			return nil
		}
		if seen[ref.Offset] {
			return ErrMapInvalid
		}
		seen[ref.Offset] = true
		b, err := mapReadAtV3(f, ref.Offset, 4096, size)
		if err != nil {
			return err
		}
		level := remaining - 1
		span := coverageTreeSpan(level)
		count := (min(coverageTreeSpan(remaining), shape.pages-first) + span - 1) / span
		hash := mapDigestV3(coverageIndexDomain, b[:4064])
		generation := le.Uint64(b[40:])
		if string(b[:4]) != "CLI3" || le.Uint16(b[4:]) != uint16(mapFormatIDCoverage) || le.Uint16(b[6:]) != level || !bytes.Equal(b[8:24], d.UUID[:]) || !bytes.Equal(b[24:40], d.MapLineage[:]) || generation == 0 || generation > d.MapGeneration || le.Uint64(b[48:]) != first || uint64(le.Uint32(b[56:])) != count || !mapZeroV3(b[60:64]) || hash != ref.Hash || !bytes.Equal(hash[:], b[4064:]) || !mapZeroV3(b[64+40*count:4064]) {
			return ErrMapInvalid
		}
		indexes[level][first/coverageTreeSpan(remaining)] = ref
		for i := uint64(0); i < count; i++ {
			at := 64 + 40*i
			child := mapPageRefV3{Offset: le.Uint64(b[at:])}
			copy(child.Hash[:], b[at+8:at+40])
			if err := walk(child, remaining-1, first+i*span); err != nil {
				return err
			}
		}
		return nil
	}
	span := coverageTreeSpan(height)
	count := (shape.pages + span - 1) / span
	if !mapZeroV3(root[96+40*count : 4064]) {
		return nil, ErrMapInvalid
	}
	for i := uint64(0); i < count; i++ {
		at := 96 + 40*i
		child := mapPageRefV3{Offset: le.Uint64(root[at:])}
		copy(child.Hash[:], root[at+8:at+40])
		if err := walk(child, height, i*span); err != nil {
			return nil, err
		}
	}
	all := leaves
	for _, refs := range indexes {
		all = append(all, refs...)
	}
	return all, nil
}
