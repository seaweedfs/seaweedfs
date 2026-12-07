package storage

import (
	"context"
	"math"
	"time"
)

// lockFastWALAppend reserves this call's append capacity without a queue ticket.
// Success returns with s.mu held: no other production append can consume the
// observed room until this call appends or refuses. The queue check is atomic
// with that reservation under queueMu. A waiter arriving later must sample
// capacity under s.mu, after this reservation has finished.
//
// Lock order is s.mu -> descriptor snapshot -> writer snapshot -> queueMu;
// descriptor/writer locks are released before queueMu. queueMu covers no file
// I/O, callback or waiting lock. False returns with every lock released.
func (s *WALStore) lockFastWALAppend(ctx context.Context, deadline time.Time, blocks int) (bool, error) {
	a := s.admission
	if a == nil || s.v3 == nil {
		return false, nil
	}
	started := time.Now()
	s.mu.Lock()
	s.instr.recordWriteCommitLockWait(time.Since(started))
	keep := false
	defer func() {
		if !keep {
			s.mu.Unlock()
		}
	}()
	if s.closed {
		return false, errVolumeClosed
	}
	if err := s.writeBudgetError(ctx, deadline, nil); err != nil {
		return false, err
	}
	w := s.v3.w
	if w == nil {
		return false, nil
	}
	d, floor, valid := s.v3.pub.walSnapshotV3()
	w.mu.Lock()
	head, nonce := w.head, w.nonce
	w.mu.Unlock()
	if !valid || d.WALSize == 0 || d.BlockSize == 0 || nonce != d.Nonce || head < floor || head-floor > d.WALSize {
		return false, nil
	}
	// The normal encoder remains the format/geometry authority. Do not overflow
	// its size arithmetic when deciding whether this optional path is available.
	if blocks <= 0 || uint64(blocks) > (math.MaxUint32-walEntryHeaderSizeV3)/uint64(d.BlockSize) {
		return false, nil
	}
	size := uint64(walEntryHeaderSizeV3) + uint64(blocks)*uint64(d.BlockSize)
	remaining := d.WALSize - head%d.WALSize
	gap := uint64(0)
	if size > remaining {
		gap = remaining
	}
	free := d.WALSize - (head - floor)
	if gap > free || size > free-gap || gap > counterMaxV3-head || size > counterMaxV3-head-gap {
		return false, nil
	}
	a.queueMu.Lock()
	if a.first != nil || a.active != nil || len(a.sem) != 0 {
		a.queueMu.Unlock()
		return false, nil
	}
	// s.mu is still held: this capacity cannot be consumed by another append.
	keep = true
	a.queueMu.Unlock()
	if float64(head-floor)/float64(d.WALSize) >= a.softMark {
		a.notifyFn()
	}
	return true, nil
}
