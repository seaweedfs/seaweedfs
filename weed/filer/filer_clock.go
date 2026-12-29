package filer

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// maxClockLead is the largest lead of a peer's clock that stamps follow. A
// subscriber gets a change once the clock of every filer has passed its
// stamp, so to follow a clock that is far off would hold back all changes.
const maxClockLead = 500 * time.Millisecond

// clockLeadWindow is how long a measured lead counts at least; it counts
// twice that at most, so a clock that was set back is soon followed.
var clockLeadWindow = time.Minute

// clockLead is how far the clock of the fastest filer is ahead of this one's.
//
// The stamp of a change decides which of two changes to a path is the later one,
// here, on the peers and in the clients. With stamps from each filer's own clock,
// a change made after one on a faster filer gets a lower stamp than that one, and
// is dropped as the older. So stamps are taken this much ahead of the wall clock.
//
// The lead is measured from the delivery claims of the peers (see peerClock). A
// claim never exceeds its sender's clock, so what it shows is too little by the
// time it was under way, never too much: the most of a window is the best value.
// Claims stay on the sender's own clock, whatever its stamps are ahead by, or two
// filers would keep up each other's lead once the fast clock is set right.
type clockLead struct {
	since             time.Time // start of the current window
	current, previous int64     // the largest lead in it, and in the one before
}

// note takes a lead that was measured at now.
func (c *clockLead) note(leadNs int64, now time.Time) {
	c.roll(now)
	c.current = max(c.current, leadNs)
}

// ns is the lead at now.
func (c *clockLead) ns(now time.Time) int64 {
	c.roll(now)
	return max(c.current, c.previous)
}

// roll goes on to the window now is in, also when no claims come any more.
func (c *clockLead) roll(now time.Time) {
	switch age := now.Sub(c.since); {
	case age >= 2*clockLeadWindow:
		c.since, c.current, c.previous = now, 0, 0
	case age >= clockLeadWindow:
		c.since, c.current, c.previous = c.since.Add(clockLeadWindow), 0, c.current
	}
}

// peerClock follows the clock of one peer, by what a subscription to it brings.
type peerClock struct {
	peer     pb.ServerAddress
	inflight *metaLogInflight // its stamps keep up with the peer
	lead     clockLead        // of this peer alone, as its claims show it
	noted    time.Time        // the last claim, or when event last noted the lead again
	warned   time.Time
}

// claim takes a delivery claim of the peer that arrived at now.
func (p *peerClock) claim(claimTsNs int64, now time.Time) {
	p.noted = now
	leadNs := claimTsNs - now.UnixNano()
	if leadNs > int64(maxClockLead) {
		if now.Sub(p.warned) >= clockLeadWindow {
			p.warned = now
			glog.Warningf("the clock of filer %s is %v ahead, too far to follow: changes made on this filer can be dropped as older ones until the clocks are set right", p.peer, time.Duration(leadNs))
		}
		leadNs = 0 // counts as not ahead, and what it showed before runs out
	}
	p.lead.note(leadNs, now)
	p.inflight.followClock(leadNs, now)
}

// event says that an event of the peer arrived at now. A peer claims nothing
// while its stream is behind, for however long. The events show that it is still
// there, so its lead goes on to count as the last claims showed it.
func (p *peerClock) event(now time.Time) {
	if now.Sub(p.noted) < clockLeadWindow/2 {
		return
	}
	p.noted = now
	p.inflight.followClock(max(p.lead.current, p.lead.previous), now)
}

// KvKeyMetaLogClock keeps in the filer store how far the stamps and claims of the
// metadata log have come. They do not go back while a filer runs, and must not
// over a restart either: peers and subscribers go on after what they have read. A
// filer that starts with its clock behind would stamp its changes below that, and
// none of them would ever get these.
const KvKeyMetaLogClock = "filer.metaLog.clock.v1"

// keptMetaLogClock is what the saves under KvKeyMetaLogClock need.
type keptMetaLogClock struct {
	sync.Mutex             // a save must not land after a later one
	ownStore   atomic.Bool // no other filer uses the store
}

// metaLogClockKeys are the keys the clock is kept under, the first one in a store
// of its own, whatever the filer is called when it starts again. In a store that
// others use too, or while that is not known, it is the last one. A pod that is
// started again often has another address, but still its host name.
func (f *Filer) metaLogClockKeys() []string {
	if f.Dlm == nil {
		return []string{KvKeyMetaLogClock}
	}
	return []string{KvKeyMetaLogClock, KvKeyMetaLogClock + "." + f.logWriterHost()}
}

// loopKeepMetaLogClock saves it while the filer runs, for a start after a crash.
func (f *Filer) loopKeepMetaLogClock() {
	ticker := time.NewTicker(LogFlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-f.deletionQuit:
			return
		case <-ticker.C:
			// the filer has met its peers by now
			f.metaLogClock.ownStore.Store(!f.MetaAggregator.storeShared.Load())
			f.keepMetaLogClock(LogFlushInterval)
		}
	}
}

// keepMetaLogClock saves what is reached now, and what can be reached until the
// next save.
func (f *Filer) keepMetaLogClock(untilNext time.Duration) {
	f.metaLogClock.Lock()
	defer f.metaLogClock.Unlock()
	reached := f.metaLogInflight.fence()
	value := make([]byte, 16)
	util.Uint64toBytes(value, uint64(reached))
	util.Uint64toBytes(value[8:], uint64(reached+int64(untilNext)))
	keys := f.metaLogClockKeys()
	key := keys[len(keys)-1]
	if f.metaLogClock.ownStore.Load() {
		key = keys[0]
	}
	if err := f.Store.KvPut(context.Background(), []byte(key), value); err != nil {
		glog.Warningf("save %s: %v", key, err)
	}
}

// restoreMetaLogClock goes on from what the last run had reached if the clock is
// behind that. If it crashed and the clock is behind by less than what it can
// have reached since its last save, that cannot be told from a clock that is
// right.
func (f *Filer) restoreMetaLogClock() {
	var reached, end int64
	for _, key := range f.metaLogClockKeys() {
		var value []byte
		if err := util.Retry("read "+key, func() (err error) {
			if value, err = f.Store.KvGet(context.Background(), []byte(key)); errors.Is(err, ErrKvNotFound) {
				return nil
			}
			return err
		}); err != nil {
			glog.Errorf("read %s: %v", key, err)
		} else if len(value) == 16 {
			reached = max(reached, int64(util.BytesToUint64(value[:8])))
			end = max(end, int64(util.BytesToUint64(value[8:])))
		}
	}
	if behind := time.Duration(reached - time.Now().UnixNano()); behind > 0 {
		glog.Warningf("the clock is %v behind what this filer has already reported: changes are stamped after that until the clock has passed it", behind)
		f.metaLogInflight.delivered(end)
		f.startedTsNs = max(f.startedTsNs, end) // what the last run wrote is from before this start
	}
}
