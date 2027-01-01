package storage

import (
	"slices"
	"sort"
)

// heldLogV3 says where in the ring the records are that the ring still holds:
// the retained ones, and those the tail has released and the writer has not
// come round to. A replica that lacks no other entry is brought back from the
// log. It is volatile: an open finds the retained records only, because its
// drop fence zeroes the rest of the ring. The writer's lock guards it.
type heldLogV3 struct {
	size    uint64       // of the ring
	next    uint64       // the LSN that continues the run of records
	written uint64       // the ring took bytes up to this cursor
	marks   []heldMarkV3 // records of the run, in order, a 1024th of the ring apart
}

// heldMarkV3: the record that starts at the cursor at starts with lsn.
type heldMarkV3 struct{ lsn, at uint64 }

// overwrite notes that the ring takes bytes up to the cursor to, and drops the
// marks of the records that lose theirs.
func (h *heldLogV3) overwrite(to uint64) {
	h.written = max(h.written, to)
	n := 0
	for n < len(h.marks) && !h.whole(h.marks[n].at) {
		n++
	}
	h.marks = slices.Delete(h.marks, 0, n)
}

// whole: no record from the cursor at on has lost a byte.
func (h *heldLogV3) whole(at uint64) bool { return h.written <= at || h.written-at <= h.size }

// add notes the record of [first, last] at the cursor at. One that does not
// continue the run starts a new one: a scan delivers no LSN after a gap.
func (h *heldLogV3) add(first, last, at uint64) {
	if first != h.next {
		h.marks = h.marks[:0]
	}
	h.next = last + 1
	if n := len(h.marks); n == 0 || at-h.marks[n-1].at >= h.size/1024 {
		h.marks = append(h.marks, heldMarkV3{first, at})
	}
}

// cut ends the run: what the ring holds below next is not this store's history.
func (h *heldLogV3) cut(next uint64) { h.marks, h.next = h.marks[:0], next }

// heldFromV3 is the first LSN of the run that the ring holds, or next, the
// store's next LSN, if the run does not reach it (a frontier set without records).
func (w *walWriterV3) heldFromV3(next uint64) uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.held.next != next || len(w.held.marks) == 0 {
		return next
	}
	return w.held.marks[0].lsn
}

// heldAtV3 is the cursor of the last marked record that starts at or below lsn.
func (w *walWriterV3) heldAtV3(lsn uint64) (at uint64, ok bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	i := sort.Search(len(w.held.marks), func(i int) bool { return w.held.marks[i].lsn > lsn })
	if i == 0 {
		return 0, false
	}
	return w.held.marks[i-1].at, true
}

// heldWholeV3 reports whether the ring still holds every record from the
// cursor at on. The writer's lock excludes an append that is under way.
func (w *walWriterV3) heldWholeV3(at uint64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.held.whole(at)
}

// cutHeldV3: a BASE replaces every entry below next.
func (w *walWriterV3) cutHeldV3(next uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.held.cut(next)
}
