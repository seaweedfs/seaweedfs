package chunkstore

import (
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"sync"
)

// One counter owner per catalog/volume, shared by its temporary store handles.
// Only a successful store reply is acknowledged; an unknown reply is not proof.
type headWriteCounters struct {
	mu     sync.Mutex
	counts map[layout.HeadWriteCause]uint64
}

func (c *headWriteCounters) record(cause layout.HeadWriteCause) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.counts == nil {
		c.counts = make(map[layout.HeadWriteCause]uint64)
	}
	c.counts[cause]++
}

// HeadWrites returns acknowledged HEAD-write counts by census cause since this
// catalog started. Missing causes are zero. Returned maps are independent.
func (s *LayoutStore) HeadWrites() map[layout.HeadWriteCause]uint64 {
	if s.headWrites == nil {
		return nil
	}
	s.headWrites.mu.Lock()
	defer s.headWrites.mu.Unlock()
	out := make(map[layout.HeadWriteCause]uint64, len(s.headWrites.counts))
	for cause, n := range s.headWrites.counts {
		out[cause] = n
	}
	return out
}
