package filer

import (
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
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
