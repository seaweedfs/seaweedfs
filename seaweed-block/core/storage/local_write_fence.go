package storage

import (
	"context"
	"errors"
)

// LocalWriteFencer is a store that can stop numbering entries itself. Write,
// WriteBatch and RewriteBlock append at the store's next LSN, which only a
// primary's store may do: a replica's entries carry the LSNs that its primary
// gave them (ApplyEntry, which is not fenced).
//
// Once FenceLocalWrites has returned, no local write appends anything until
// AdmitLocalWrites: one that still waits for WAL room, a lock or the disk ends
// with ErrLocalWritesFenced, or with its own deadline if that comes first. A
// command that arrived before the fence appends nothing after it either: its
// guest may have written to the other primary since. A store is opened with
// local writes admitted.
type LocalWriteFencer interface {
	FenceLocalWrites()
	AdmitLocalWrites()
}

// ErrLocalWritesFenced refuses a write that this store would have numbered
// itself while it is not a primary's. The refused call appended nothing.
var ErrLocalWritesFenced = errors.New("storage: local writes are fenced: another replica is the volume's primary")

var _ LocalWriteFencer = (*WALStore)(nil)

// FenceLocalWrites is LocalWriteFencer's. Every local write reads the fence
// under s.mu before it takes an LSN (writeBudgetError): one that has read it
// already holds s.mu, and has appended when the lock is free.
func (s *WALStore) FenceLocalWrites() {
	s.localFence.Or(1)
	s.mu.Lock()
	defer s.mu.Unlock()
}

// AdmitLocalWrites is LocalWriteFencer's.
func (s *WALStore) AdmitLocalWrites() {
	if n := s.localFence.Load(); n&1 == 1 {
		s.localFence.CompareAndSwap(n, n+1)
	}
}

// locallyFenced reports whether a local write must not append: the fence is
// set, or it was set after the write's command had arrived.
func (s *WALStore) locallyFenced(ctx context.Context) bool {
	n := s.localFence.Load()
	command := writeArrivalFor(ctx, s)
	return n&1 == 1 || command != nil && command.fence != n
}
