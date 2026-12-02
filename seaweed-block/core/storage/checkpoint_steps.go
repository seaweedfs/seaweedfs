package storage

import (
	"sync/atomic"
	"time"
)

// The steps of a flusher checkpoint, each timed where its I/O or wait
// happens. map_write and map_fsync are the owned map file's; slot_write and
// slot_fsync are the descriptor slots in the store file, whose fsync also
// writes back every other dirty page of that file (the WAL and the extent).
const (
	ckptHooks         = iota // BeforeCheckpointAdvance of the metadata and the chunk layer
	ckptMapWrite             // the owned map candidate's page writes (map file)
	ckptMapFsync             // the owned map file's fsyncs
	ckptLeaderWait           // waiting for the leader role (syncMu)
	ckptStoreLockWait        // waiting for the store lock (WALStore.mu)
	ckptSlotWrite            // descriptor slot writes (store file)
	ckptSlotFsync            // descriptor slot fsyncs (store file)
	ckptRetire               // retiring the dirty entries at or below the checkpoint
	ckptSteps
)

var ckptStepNames = [ckptSteps]string{"hooks", "map_write", "map_fsync", "leader_wait", "store_lock_wait", "slot_write", "slot_fsync", "retire"}

// checkpointSteps times the steps of the flusher's checkpoints. Atomics
// only: a status read never waits behind the step it reports.
type checkpointSteps struct {
	cur   atomic.Int32 // the step in progress + 1; 0: none
	since atomic.Int64 // when it started (unix ns)
	nanos [ckptSteps]atomic.Uint64
	count [ckptSteps]atomic.Uint64
	bytes [ckptSteps]atomic.Uint64
}

// enter marks step as in progress and returns its end, which adds the
// elapsed time and the bytes the step wrote, and restores the enclosing step.
func (c *checkpointSteps) enter(step int) func(bytes int) {
	if c == nil {
		return func(int) {}
	}
	prev, prevSince := c.cur.Load(), c.since.Load()
	start := time.Now()
	c.cur.Store(int32(step + 1))
	c.since.Store(start.UnixNano())
	return func(n int) {
		c.nanos[step].Add(uint64(time.Since(start).Nanoseconds()))
		c.count[step].Add(1)
		if n > 0 {
			c.bytes[step].Add(uint64(n))
		}
		c.cur.Store(prev)
		c.since.Store(prevSince)
	}
}

// CheckpointStepStatus is the flusher checkpoint's per-step timing in this
// open. Step and Since name the step in progress (empty when none). Nanos,
// Count and Bytes are cumulative per step name: hooks, map_write, map_fsync
// (the owned map file), leader_wait, store_lock_wait, slot_write, slot_fsync
// (the store file's descriptor slots; its fsync also writes back the file's
// other dirty pages) and retire. Bytes are the bytes a step wrote.
type CheckpointStepStatus struct {
	Step  string            `json:",omitempty"` // the step in progress: hooks, map_write, map_fsync, leader_wait, store_lock_wait, slot_write, slot_fsync or retire
	Since time.Time         `json:",omitempty"` // when the step in progress started
	Nanos map[string]uint64 `json:",omitempty"` // cumulative nanoseconds per step name
	Count map[string]uint64 `json:",omitempty"` // how many times each step ran
	Bytes map[string]uint64 `json:",omitempty"` // bytes each writing step wrote (map_write: the owned map file; slot_write: the store file's descriptor slots)
}

func (c *checkpointSteps) status() CheckpointStepStatus {
	var st CheckpointStepStatus
	if p := c.cur.Load(); p > 0 && int(p) <= ckptSteps {
		st.Step = ckptStepNames[p-1]
		st.Since = time.Unix(0, c.since.Load())
	}
	for i, name := range ckptStepNames {
		if n := c.count[i].Load(); n > 0 {
			if st.Nanos == nil {
				st.Nanos, st.Count, st.Bytes = map[string]uint64{}, map[string]uint64{}, map[string]uint64{}
			}
			st.Nanos[name], st.Count[name] = c.nanos[i].Load(), n
			if b := c.bytes[i].Load(); b > 0 {
				st.Bytes[name] = b
			}
		}
	}
	return st
}
