package chunkstore

import (
	"sync"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// One counter owner per catalog/volume, shared by its temporary store handles.
// Only a successful store reply is acknowledged; an unknown reply is not proof.
type headWriteCounters struct {
	mu      sync.Mutex
	counts  map[layout.HeadWriteCause]uint64
	unknown map[layout.HeadWriteCause]uint64
}

func (c *headWriteCounters) record(cause layout.HeadWriteCause) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.counts == nil {
		c.counts = make(map[layout.HeadWriteCause]uint64)
	}
	c.counts[cause]++
}

func (c *headWriteCounters) recordUnknown(cause layout.HeadWriteCause) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.unknown == nil {
		c.unknown = make(map[layout.HeadWriteCause]uint64)
	}
	c.unknown[cause]++
}

// HeadWrites returns acknowledged HEAD-write counts by census cause since this
// catalog started. Missing causes are zero. Returned maps are independent.
func (s *LayoutStore) HeadWrites() map[layout.HeadWriteCause]uint64 {
	acked, _ := s.HeadWriteOutcomes()
	return acked
}

// HeadWriteOutcomes snapshots acknowledged and unknown-outcome counts under one
// lock. Unknown counts describe answers, never whether HEAD persisted a write.
func (s *LayoutStore) HeadWriteOutcomes() (acked, unknown map[layout.HeadWriteCause]uint64) {
	if s.headWrites == nil {
		return nil, nil
	}
	s.headWrites.mu.Lock()
	defer s.headWrites.mu.Unlock()
	acked = make(map[layout.HeadWriteCause]uint64, len(s.headWrites.counts))
	unknown = make(map[layout.HeadWriteCause]uint64, len(s.headWrites.unknown))
	for cause, n := range s.headWrites.counts {
		acked[cause] = n
	}
	for cause, n := range s.headWrites.unknown {
		unknown[cause] = n
	}
	return acked, unknown
}
