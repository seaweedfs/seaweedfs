package storage

import "container/heap"

// All bookkeeping below uses the existing liveMu. Immutable reference-tree
// nodes propagate extent pins only on zero-to-one/one-to-zero transitions;
// retaining an unchanged subtree is constant work.
type mapPageHeap struct {
	pages   []uint64
	maximum bool
	index   map[uint64]int
}

func (h mapPageHeap) Len() int { return len(h.pages) }
func (h mapPageHeap) Less(i, j int) bool {
	if h.maximum {
		return h.pages[i] > h.pages[j]
	}
	return h.pages[i] < h.pages[j]
}
func (h mapPageHeap) Swap(i, j int) {
	h.pages[i], h.pages[j] = h.pages[j], h.pages[i]
	h.index[h.pages[i]] = i
	h.index[h.pages[j]] = j
}
func (h *mapPageHeap) Push(v any) {
	page := v.(uint64)
	h.index[page] = len(h.pages)
	h.pages = append(h.pages, page)
}
func (h *mapPageHeap) Pop() any {
	i := len(h.pages) - 1
	v := h.pages[i]
	h.pages = h.pages[:i]
	delete(h.index, v)
	return v
}
func (h *mapPageHeap) put(page uint64) {
	if _, ok := h.index[page]; !ok {
		heap.Push(h, page)
	}
}
func (h *mapPageHeap) remove(page uint64) {
	if i, ok := h.index[page]; ok {
		heap.Remove(h, i)
	}
}

type mapExtentPins struct {
	nodes       map[*mapRefNode]uint64
	pages       map[uint64]uint64
	free        mapPageHeap
	high        mapPageHeap
	end         uint64
	initialized bool
}

func newMapExtentPins() mapExtentPins {
	return mapExtentPins{nodes: make(map[*mapRefNode]uint64), pages: make(map[uint64]uint64), free: mapPageHeap{index: make(map[uint64]int)}, high: mapPageHeap{maximum: true, index: make(map[uint64]int)}}
}
func (p *mapExtentPins) page(index uint64, add bool) {
	n := p.pages[index]
	if add {
		if n == 0 {
			p.free.remove(index)
			p.high.put(index)
		}
		p.pages[index] = n + 1
	} else {
		if n == 0 {
			panic("unbalanced map extent pin")
		}
		if n == 1 {
			delete(p.pages, index)
			p.high.remove(index)
			if p.initialized && index < p.end {
				p.free.put(index)
			}
		} else {
			p.pages[index] = n - 1
		}
	}
}
func (p *mapExtentPins) node(n *mapRefNode, add bool) {
	if n == nil {
		return
	}
	count := p.nodes[n]
	if add {
		p.nodes[n] = count + 1
		if count != 0 {
			return
		}
	} else {
		if count == 0 {
			panic("unbalanced map reference pin")
		}
		if count > 1 {
			p.nodes[n] = count - 1
			return
		}
		delete(p.nodes, n)
	}
	if n.children != nil {
		for _, child := range n.children {
			p.node(child, add)
		}
	} else {
		for _, ref := range n.values {
			if !isCoverageZeroRef(ref) {
				p.page(ref.Offset/4096, add)
			}
		}
	}
}
func (p *mapExtentPins) root(x mapRootExtentsV3, add bool) {
	for page := x.rootOff / 4096; page < (x.rootOff+x.rootLen)/4096; page++ {
		p.page(page, add)
	}
	p.node(x.refs.root, add)
}
func (p *mapExtentPins) syncFileSize(fileBytes uint64) {
	if p.initialized {
		end := (fileBytes + 4095) / 4096
		for page := p.end; page < end; page++ {
			if p.pages[page] == 0 {
				p.free.put(page)
			}
		}
		// Truncated free indexes stay outside the eligible [0,end) range.
		// Keeping their unique heap entries avoids an O(S) sweep at truncation;
		// extension can reuse them, and pinning removes one by its index.

		p.end = end
		return
	}
	p.end = (fileBytes + 4095) / 4096
	for i := uint64(0); i < p.end; i++ {
		if p.pages[i] == 0 {
			p.free.index[i] = len(p.free.pages)
			p.free.pages = append(p.free.pages, i)
		}
	}
	heap.Init(&p.free)
	p.initialized = true
}
func (p *mapExtentPins) highest() uint64 {
	for p.high.Len() > 0 {
		page := p.high.pages[0]
		if p.pages[page] != 0 {
			return page + 1
		}
		heap.Pop(&p.high)
	}
	return 0
}
func (p *mapExtentPins) reserve() uint64 {
	var page uint64
	for p.free.Len() > 0 && p.free.pages[0] < p.end {
		page = heap.Pop(&p.free).(uint64)
		if page < p.end && p.pages[page] == 0 {
			p.page(page, true)
			return page * 4096
		}
	}
	// Even a stale high-water observation must never return a pinned page.
	for p.pages[p.end] != 0 {
		p.end++
	}
	page = p.end
	p.end++
	p.page(page, true)
	return page * 4096
}

type coverageExtentReservation struct {
	m        *chunkLSNMapV3
	prior    mapRootExtentsV3
	hasPrior bool
	pages    []uint64
}

func (m *chunkLSNMapV3) reserveCoverageV3(prior *chunkMapCandidateV3, fileBytes uint64) (*coverageExtentReservation, uint64, uint64, bool) {
	m.liveMu.Lock()
	defer m.liveMu.Unlock()
	r := &coverageExtentReservation{m: m}
	if prior != nil {
		x, ok := m.live.roots[mapRootKeyV3{prior.rootOffset, prior.generation}]
		if !ok {
			return nil, 0, 0, false
		}
		r.prior, r.hasPrior = x, true
		m.live.pins.root(x, true)
	}
	m.live.pins.syncFileSize(fileBytes)
	return r, uint64(len(m.live.pins.pages)) * 4096, m.live.pins.highest() * 4096, true
}
func (r *coverageExtentReservation) alloc(bytes uint64) uint64 {
	if bytes != 4096 {
		panic("coverage extent must be one page")
	}
	r.m.liveMu.Lock()
	defer r.m.liveMu.Unlock()
	at := r.m.live.pins.reserve()
	r.pages = append(r.pages, at/4096)
	return at
}
func (r *coverageExtentReservation) truncated(bytes uint64) {
	r.m.liveMu.Lock()
	r.m.live.pins.syncFileSize(bytes)
	r.m.liveMu.Unlock()
}
func (r *coverageExtentReservation) release() {
	r.m.liveMu.Lock()
	defer r.m.liveMu.Unlock()
	for _, page := range r.pages {
		r.m.live.pins.page(page, false)
	}
	if r.hasPrior {
		r.m.live.pins.root(r.prior, false)
	}
}
