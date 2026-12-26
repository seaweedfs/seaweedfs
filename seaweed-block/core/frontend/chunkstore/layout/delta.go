package layout

import (
	"fmt"
	"sort"
)

// A commit by change (cost table K3): the new root is the previous root with
// only the changed shards' segments replaced, each built from that shard's
// previous segment and the changed entries. Nothing here reads, writes or
// visits an unchanged shard, so the work grows with the change, not with the
// volume; the result is the root Build of the whole new manifest would name
// (TestDeltaRootIsBuildsRoot).

// ApplySegment returns shard's segment after changes: prev's entries, with
// each changed index set to its new reference, or removed where the change
// is nil (the index reads as zeros). prev is the shard's previous segment
// (zero Segment when the shard had none). empty reports a segment with no
// entry left: the shard leaves the root. prev is not modified.
func ApplySegment(prev Segment, shard uint64, changes map[uint64]*Ref) (seg Segment, empty bool, err error) {
	if len(prev.Chunks) > 0 && prev.Shard != shard {
		return Segment{}, false, fmt.Errorf("%w: previous segment of shard %d given for shard %d", ErrMalformed, prev.Shard, shard)
	}
	out := Segment{Shard: shard, Chunks: make(map[uint64]Ref, len(prev.Chunks)+len(changes))}
	for i, r := range prev.Chunks {
		out.Chunks[i] = r
	}
	for i, r := range changes {
		if Shard(i) != shard {
			return Segment{}, false, fmt.Errorf("%w: change of chunk %d is not in shard %d", ErrMalformed, i, shard)
		}
		if r == nil {
			delete(out.Chunks, i)
			continue
		}
		if r.Chunk.Index != i {
			return Segment{}, false, fmt.Errorf("%w: change at %d names chunk %d", ErrMalformed, i, r.Chunk.Index)
		}
		out.Chunks[i] = *r
	}
	return out, len(out.Chunks) == 0, nil
}

// RootWith returns prev with the given shards' segments replaced: a nil name
// removes the shard (its segment became empty). prev is not modified.
func RootWith(prev Root, segs map[uint64]*SegName) (Root, error) {
	out := Root{Segments: make(map[uint64]SegName, len(prev.Segments)+len(segs))}
	for sh, n := range prev.Segments {
		out.Segments[sh] = n
	}
	for sh, n := range segs {
		if n == nil {
			delete(out.Segments, sh)
			continue
		}
		if n.Shard != sh {
			return Root{}, fmt.Errorf("%w: segment of shard %d given for shard %d", ErrMalformed, n.Shard, sh)
		}
		out.Segments[sh] = *n
	}
	return out, nil
}

// ChangesByShard groups changes (chunk index -> new reference, nil = zeros)
// by shard, the shards in ascending order.
func ChangesByShard(changes map[uint64]*Ref) ([]uint64, map[uint64]map[uint64]*Ref) {
	by := map[uint64]map[uint64]*Ref{}
	for i, r := range changes {
		sh := Shard(i)
		if by[sh] == nil {
			by[sh] = map[uint64]*Ref{}
		}
		by[sh][i] = r
	}
	shards := make([]uint64, 0, len(by))
	for sh := range by {
		shards = append(shards, sh)
	}
	sort.Slice(shards, func(a, b int) bool { return shards[a] < shards[b] })
	return shards, by
}

// BuildDelta is Build by change: the root of base's image after changes, and
// the bytes of every segment it names that base does not (the changed
// shards' new segments), keyed by name. prev holds the previous segment of
// every changed shard that base names, and only those; each must be the
// segment base names for its shard (a segment of another root would rebuild
// a shard from the wrong image).
func BuildDelta(base Root, prev map[uint64]Segment, changes map[uint64]*Ref) (Root, map[SegName][]byte, error) {
	return BuildDeltaAt(base, prev, changes, 0)
}

// BuildDeltaAt is BuildDelta for the session of g: the changed shards' new
// segments are named by g (0: unnamed). A previous segment is checked under
// the name base gives it.
func BuildDeltaAt(base Root, prev map[uint64]Segment, changes map[uint64]*Ref, gen uint64) (Root, map[SegName][]byte, error) {
	shards, by := ChangesByShard(changes)
	for sh := range prev {
		if _, ok := by[sh]; !ok {
			return Root{}, nil, fmt.Errorf("%w: previous segment of shard %d, which has no change", ErrMalformed, sh)
		}
	}
	names := map[uint64]*SegName{}
	segs := map[SegName][]byte{}
	for _, sh := range shards {
		p, have := prev[sh]
		want, named := base.Segments[sh]
		if have != named {
			return Root{}, nil, fmt.Errorf("%w: shard %d: previous segment given %v, base names one %v", ErrMalformed, sh, have, named)
		}
		if have {
			n, _, err := NameSegmentAt(p, want.SessionGen)
			if err != nil {
				return Root{}, nil, err
			}
			if n != want {
				return Root{}, nil, fmt.Errorf("%w: shard %d: previous segment %s is not the base's %s", ErrMalformed, sh, n, want)
			}
		}
		seg, empty, err := ApplySegment(p, sh, by[sh])
		if err != nil {
			return Root{}, nil, err
		}
		if empty {
			names[sh] = nil
			continue
		}
		n, b, err := NameSegmentAt(seg, gen)
		if err != nil {
			return Root{}, nil, err
		}
		names[sh] = &n
		if !named || n != want {
			segs[n] = b
		}
	}
	root, err := RootWith(base, names)
	if err != nil {
		return Root{}, nil, err
	}
	return root, segs, nil
}
