package storage

// Map candidates own immutable entry pages. Reusing a page shares its values,
// never the caller's mutable entry slice. Updating a page copies only the path
// to that leaf; there is no full pointer-vector copy at the root either.
const mapEntryLeafSize = 128
const mapEntryBranchBits = 6
const mapEntryFanout = 1 << mapEntryBranchBits

type mapEntryNode struct {
	children *[mapEntryFanout]*mapEntryNode
	values   []chunkLSNEntryV3
}

type mapEntrySnapshot struct {
	root  *mapEntryNode
	count int
	depth uint
}

func (s mapEntrySnapshot) len() int { return s.count }

func (s mapEntrySnapshot) leaf(page int) *mapEntryNode {
	n := s.root
	for depth := s.depth; depth > 0 && n != nil; depth-- {
		n = n.children[(uint(page)>>((depth-1)*mapEntryBranchBits))&(mapEntryFanout-1)]
	}
	return n
}

func (s mapEntrySnapshot) at(index int) chunkLSNEntryV3 {
	if index < 0 || index >= s.count {
		panic("map entry index out of range")
	}
	return s.leaf(index / mapEntryLeafSize).values[index%mapEntryLeafSize]
}

func replaceMapEntryLeaf(n *mapEntryNode, depth uint, page int, values []chunkLSNEntryV3) *mapEntryNode {
	if depth == 0 {
		return &mapEntryNode{values: values}
	}
	children := new([mapEntryFanout]*mapEntryNode)
	if n != nil {
		*children = *n.children
	}
	index := (uint(page) >> ((depth - 1) * mapEntryBranchBits)) & (mapEntryFanout - 1)
	children[index] = replaceMapEntryLeaf(children[index], depth-1, page, values)
	return &mapEntryNode{children: children}
}

func snapshotMapEntries(entries []chunkLSNEntryV3, prior mapEntrySnapshot) mapEntrySnapshot {
	s := prior
	if prior.count != len(entries) {
		s = mapEntrySnapshot{count: len(entries)}
		pages := (len(entries) + mapEntryLeafSize - 1) / mapEntryLeafSize
		for span := mapEntryFanout; pages > 1; pages = (pages + span - 1) / span {
			s.depth++
		}
	}
	for start := 0; start < len(entries); start += mapEntryLeafSize {
		end := min(start+mapEntryLeafSize, len(entries))
		page := start / mapEntryLeafSize
		old := s.leaf(page)
		same := old != nil && len(old.values) == end-start
		if same {
			for i, value := range old.values {
				if value != entries[start+i] {
					same = false
					break
				}
			}
		}
		if same {
			continue
		}
		values := append([]chunkLSNEntryV3(nil), entries[start:end]...)
		s.root = replaceMapEntryLeaf(s.root, s.depth, page, values)
	}
	return s
}

func (s mapEntrySnapshot) copyInto(dst []chunkLSNEntryV3, start int) {
	for len(dst) > 0 {
		page := s.leaf(start / mapEntryLeafSize).values
		n := copy(dst, page[start%mapEntryLeafSize:])
		dst, start = dst[n:], start+n
	}
}

// Whole-map materialization belongs only to callers that inherently rebuild
// every entry, such as recovery and the legacy decoder controls.
func (s mapEntrySnapshot) all() []chunkLSNEntryV3 {
	out := make([]chunkLSNEntryV3, s.count)
	s.copyInto(out, 0)
	return out
}
