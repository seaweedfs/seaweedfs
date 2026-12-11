package storage

import "context"

// The live flat map remains the O(1) read surface. This cache mirrors its
// mutations under WALStore.mu and freezes an immutable root in constant work.
// After a capture, a first write copies its leaf/path; further writes before
// the next capture reuse those private pages. The selected disk root, never
// this cache's generation, decides which captured versions are durable.
type mapEntryOwner struct{ generation uint64 }
type mapEntryBuilder struct {
	entries mapEntrySnapshot
	owner   *mapEntryOwner
}

func newMapEntryBuilder(entries mapEntrySnapshot) mapEntryBuilder {
	return mapEntryBuilder{entries: entries, owner: &mapEntryOwner{generation: 1}}
}

func (b *mapEntryBuilder) capture() mapEntrySnapshot {
	result := b.entries
	result.visitedPages = 0
	if b.owner.generation == ^uint64(0) {
		// A new private owner freezes every old page without wrapping a page's
		// ownership identity. This counter has no durable meaning.
		b.owner = &mapEntryOwner{generation: 1}
	} else {
		b.owner.generation++
	}
	return result
}

func (b *mapEntryBuilder) set(index int, value chunkLSNEntryV3) {
	if b.entries.at(index) == value {
		return
	}
	var update func(*mapEntryNode, uint) *mapEntryNode
	update = func(n *mapEntryNode, depth uint) *mapEntryNode {
		if n.owner != b.owner || n.generation != b.owner.generation {
			copyNode := *n
			copyNode.owner, copyNode.generation = b.owner, b.owner.generation
			if depth == 0 {
				copyNode.values = append([]chunkLSNEntryV3(nil), n.values...)
			} else {
				copyNode.children = new([mapEntryFanout]*mapEntryNode)
				*copyNode.children = *n.children
			}
			n = &copyNode
		}
		if depth == 0 {
			n.values[index%mapEntryLeafSize] = value
		} else {
			page := uint(index / mapEntryLeafSize)
			i := (page >> ((depth - 1) * mapEntryBranchBits)) & (mapEntryFanout - 1)
			n.children[i] = update(n.children[i], depth-1)
		}
		return n
	}
	b.entries.root = update(b.entries.root, b.entries.depth)
}

// One owner updates the O(1) live read vector and its COW view together.
// Callers cannot mutate entries by taking a pointer into the live vector.
// Every method is protected by the existing WALStore.mu.
type liveMapEntries struct {
	values []chunkLSNEntryV3
	view   mapEntryBuilder
}

func newLiveMapEntries(values []chunkLSNEntryV3, snapshot mapEntrySnapshot) liveMapEntries {
	return liveMapEntries{values: values, view: newMapEntryBuilder(snapshot)}
}
func (e liveMapEntries) len() int                 { return len(e.values) }
func (e liveMapEntries) at(i int) chunkLSNEntryV3 { return e.values[i] }
func (e liveMapEntries) all() []chunkLSNEntryV3   { return append([]chunkLSNEntryV3(nil), e.values...) }
func (e *liveMapEntries) set(i int, value chunkLSNEntryV3) {
	e.view.set(i, value)
	e.values[i] = value
}
func (e *liveMapEntries) capture() mapEntrySnapshot { return e.view.capture() }
func (e liveMapEntries) recover(ctx context.Context, phase RecoveryPhase, snapshot mapEntrySnapshot) (liveMapEntries, error) {
	values, err := copyRecoverySnapshotPhase(ctx, phase, e.values, snapshot)
	if err != nil {
		return e, err
	}
	return newLiveMapEntries(values, snapshot), nil
}
