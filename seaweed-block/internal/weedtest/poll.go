package weedtest

import (
	"fmt"
	"time"
)

// Poll is the end of a BoundedPoll.
type Poll struct {
	OK    bool   // an attempt observed by the deadline met the goal
	Tries int    // attempts dispatched
	Late  int    // answers observed after the deadline: recorded, not counted
	Why   string // without OK: the named timeout
}

// BoundedPoll polls try under one absolute deadline (stub: the reviewed
// behaviour, the bound checked only after an attempt, a late success
// counted, the pause not clamped).
func BoundedPoll(deadline time.Time, now func() time.Time, sleep func(time.Duration),
	try func(deadline time.Time) (at time.Time, apply func() (done bool, wait time.Duration))) Poll {
	var p Poll
	for {
		p.Tries++
		_, apply := try(deadline)
		done, wait := apply()
		if done {
			p.OK = true
			return p
		}
		if now().After(deadline) {
			p.Why = fmt.Sprintf("timeout after %d tries", p.Tries)
			return p
		}
		sleep(wait)
	}
}
