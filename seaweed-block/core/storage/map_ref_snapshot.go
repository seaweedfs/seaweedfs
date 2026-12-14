package storage

// Physical page references share immutable paths just like entry versions.
// A nil subtree is all virtual-zero references and needs no allocation.
const mapRefBits = 6
const mapRefFanout = 1 << mapRefBits

type mapRefNode struct {
	children *[mapRefFanout]*mapRefNode
	values   *[mapRefFanout]mapPageRefV3
}
type mapRefSnapshot struct {
	root  *mapRefNode
	count int
	depth uint
}

func emptyMapRefs(count int) mapRefSnapshot {
	s := mapRefSnapshot{count: count}
	for pages := (count + mapRefFanout - 1) / mapRefFanout; pages > 1; pages = (pages + mapRefFanout - 1) / mapRefFanout {
		s.depth++
	}
	return s
}
func snapshotMapRefs(values []mapPageRefV3, prior mapRefSnapshot) mapRefSnapshot {
	s := prior
	if s.count != len(values) {
		s = emptyMapRefs(len(values))
	}
	for i, r := range values {
		s = s.with(i, r)
	}
	return s
}
func (s mapRefSnapshot) len() int { return s.count }
func (s mapRefSnapshot) at(i int) mapPageRefV3 {
	if i < 0 || i >= s.count {
		panic("map reference index out of range")
	}
	n := s.root
	for depth := s.depth; depth > 0 && n != nil; depth-- {
		n = n.children[(uint(i)>>(depth*mapRefBits))&(mapRefFanout-1)]
	}
	if n == nil {
		return mapPageRefV3{}
	}
	return n.values[i%mapRefFanout]
}
func (s mapRefSnapshot) with(i int, value mapPageRefV3) mapRefSnapshot {
	if s.at(i) == value {
		return s
	}
	var update func(*mapRefNode, uint) *mapRefNode
	update = func(old *mapRefNode, depth uint) *mapRefNode {
		n := &mapRefNode{}
		if depth == 0 {
			n.values = new([mapRefFanout]mapPageRefV3)
			if old != nil {
				*n.values = *old.values
			}
			n.values[i%mapRefFanout] = value
		} else {
			n.children = new([mapRefFanout]*mapRefNode)
			if old != nil {
				*n.children = *old.children
			}
			index := (uint(i) >> (depth * mapRefBits)) & (mapRefFanout - 1)
			n.children[index] = update(n.children[index], depth-1)
		}
		return n
	}
	s.root = update(s.root, s.depth)
	return s
}
func (s mapRefSnapshot) rangeValues(start, end int) []mapPageRefV3 {
	out := make([]mapPageRefV3, end-start)
	for i := range out {
		out[i] = s.at(start + i)
	}
	return out
}
func (s mapRefSnapshot) all() []mapPageRefV3 { return s.rangeValues(0, s.count) }

// Visit only entry leaves whose immutable identity differs from the selected
// root. Callers translate these bounded ranges into serialized page indexes.
func (s mapEntrySnapshot) changedRanges(prior mapEntrySnapshot, visit func(int, int)) {
	var walk func(*mapEntryNode, *mapEntryNode, uint, int)
	walk = func(n, old *mapEntryNode, depth uint, start int) {
		if n == old {
			return
		}
		if depth == 0 {
			visit(start, min(start+mapEntryLeafSize, s.count))
			return
		}
		span := mapEntryLeafSize
		for d := uint(1); d < depth; d++ {
			span *= mapEntryFanout
		}
		for i, child := range n.children {
			if child == nil {
				continue
			}
			var previous *mapEntryNode
			if old != nil && old.children != nil {
				previous = old.children[i]
			}
			walk(child, previous, depth-1, start+i*span)
		}
	}
	if s.count != prior.count || s.depth != prior.depth {
		prior = mapEntrySnapshot{}
	}
	walk(s.root, prior.root, s.depth, 0)
}
