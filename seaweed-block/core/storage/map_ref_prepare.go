package storage

import (
	"encoding/binary"
	"slices"
)

func coverageRefCount(pages uint64) int {
	total := pages
	for pages > coverageTreeFanout {
		pages = (pages + coverageTreeFanout - 1) / coverageTreeFanout
		total += pages
	}
	return int(total)
}

// Only changed leaf groups and their ancestors are serialized. Reference
// pages outside those paths retain the selected root's immutable versions.
func encodeChangedCoverageRootV3(d descriptorV3, g, cb, C, zeroPosition uint64, shape mapShapeV3, refs mapRefSnapshot, changed map[uint64]bool, write func([]byte) (uint64, error)) ([]byte, mapRefSnapshot, error) {
	start, count := uint64(0), shape.pages
	var level uint16
	for count > coverageTreeFanout {
		parentStart := start + count
		groups := make(map[uint64]bool)
		for index := range changed {
			groups[index/coverageTreeFanout] = true
		}
		ordered := make([]uint64, 0, len(groups))
		for group := range groups {
			ordered = append(ordered, group)
		}
		slices.Sort(ordered)
		for _, group := range ordered {
			first := group * coverageTreeFanout
			end := min(first+coverageTreeFanout, count)
			children := refs.rangeValues(int(start+first), int(start+end))
			zero := true
			for _, r := range children {
				if !isCoverageZeroRef(r) {
					zero = false
					break
				}
			}
			ref := mapPageRefV3{}
			if !zero {
				b := make([]byte, 4096)
				copy(b, "CLI3")
				le := binary.LittleEndian
				le.PutUint16(b[4:], uint16(mapFormatIDCoverage))
				le.PutUint16(b[6:], level)
				copy(b[8:], d.UUID[:])
				copy(b[24:], d.MapLineage[:])
				le.PutUint64(b[40:], g)
				le.PutUint64(b[48:], first*coverageTreeSpan(level))
				le.PutUint32(b[56:], uint32(len(children)))
				for i, r := range children {
					at := 64 + 40*i
					le.PutUint64(b[at:], r.Offset)
					copy(b[at+8:], r.Hash[:])
				}
				ref.Hash = mapDigestV3(coverageIndexDomain, b[:4064])
				copy(b[4064:], ref.Hash[:])
				var err error
				ref.Offset, err = write(b)
				if err != nil {
					return nil, mapRefSnapshot{}, err
				}
			}
			refs = refs.with(int(parentStart+group), ref)
		}
		changed = groups
		start, count = parentStart, (count+coverageTreeFanout-1)/coverageTreeFanout
		level++
	}
	top := refs.rangeValues(int(start), int(start+count))
	return encodeCoverageRootBytesV3(d, g, cb, C, zeroPosition, shape, top, level), refs, nil
}
