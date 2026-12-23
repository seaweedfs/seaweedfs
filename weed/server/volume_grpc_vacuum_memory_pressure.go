package weed_server

import (
	"context"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util/mempressure"
)

// compactionMemoryPressurePause bounds how long one compaction waits for
// memory to fall, in all. Compaction rewrites whole volumes through the page cache, so
// on a disk that cannot keep up it adds to the pages waiting for that disk;
// pausing it lets them drain. Past the bound it goes on: vacuum must not be
// starved for good by a server that stays busy.
var compactionMemoryPressurePause = 5 * time.Minute

var compactionMemoryPressurePoll = time.Second

// compactionPause is one compaction's allowance for waiting out memory
// pressure: compactionMemoryPressurePause in all, however many of its needles
// find the container near its limit. The check runs for every needle, so a
// bound per call would let a server that stays busy pause the compaction once
// per needle. Only time spent waiting is charged: a compaction that copies
// for a while between two pauses keeps what is left.
//
// When the caller set a deadline, each pause is also at most half the time
// then left to it: the master and the vacuum worker give a small volume's
// compaction only a few minutes, and a compaction that waited out its RPC
// deadline would be cleaned up instead of committed. A pause that reaches its
// bound ends the pausing for this compaction: under pressure that does not
// lift, the copy then gets all the time that is left, rather than half of it
// again at every needle.
type compactionPause struct {
	started   bool
	remaining time.Duration
}

// waitOutMemoryPressure blocks while the container is near its memory limit,
// until the compaction's allowance is spent. It returns false only when ctx
// ends first.
func (p *compactionPause) waitOutMemoryPressure(ctx context.Context) bool {
	if !mempressure.Refusing() {
		return true
	}
	if !p.started {
		p.started = true
		p.remaining = compactionMemoryPressurePause
	}
	wait := p.remaining
	if deadline, ok := ctx.Deadline(); ok {
		wait = min(wait, time.Until(deadline)/2)
	}
	if wait <= 0 {
		return true
	}
	mempressure.Refused("volumeServer", "compact")
	glog.V(0).Infof("compaction paused: container memory is near its limit")
	start := time.Now()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	tick := time.NewTicker(compactionMemoryPressurePoll)
	defer tick.Stop()
	for mempressure.Refusing() {
		select {
		case <-ctx.Done():
			p.remaining -= time.Since(start)
			return false
		case <-timer.C:
			glog.V(0).Infof("compaction resumes after %v under memory pressure", wait)
			p.remaining = 0
			return true
		case <-tick.C:
		}
	}
	p.remaining -= time.Since(start)
	return true
}
