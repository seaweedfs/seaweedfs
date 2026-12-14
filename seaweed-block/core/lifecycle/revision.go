package lifecycle

import "sync/atomic"

// changeCount counts a store's committed changes. A reader that saw the same
// count twice saw no change in between; the count never decreases.
type changeCount struct{ n atomic.Uint64 }

func (c *changeCount) bump()        { c.n.Add(1) }
func (c *changeCount) load() uint64 { return c.n.Load() }

// Revision is the count of committed changes to the volume records.
func (s *FileStore) Revision() uint64 { return s.rev.load() }

// Revision is the count of committed changes to the placement intents.
func (s *PlacementIntentStore) Revision() uint64 { return s.rev.load() }

// Revision is the count of committed changes to the node registrations.
func (s *NodeInventoryStore) Revision() uint64 { return s.rev.load() }

// Revision is the count of committed changes to the workspace bindings,
// including the store turning uncertain.
func (s *WorkspaceBindingStore) Revision() uint64 { return s.rev.load() }

// Revision is the count of committed changes to the deletion reservations.
func (s *DeletionReservationStore) Revision() uint64 { return s.rev.load() }
