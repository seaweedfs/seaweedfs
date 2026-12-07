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

// BoundedPoll polls try under one absolute deadline. No attempt is
// dispatched at or after the deadline, and each one is handed it to bound
// its own requests. try returns when its answer was observed (zero: when
// it returned) and an apply that takes the answer into account. An answer
// observed after the deadline is late: counted in Late, never applied.
// apply says whether the goal is met and how long to pause before the
// next attempt; the pause is clamped to what the deadline leaves. Without
// success the poll ends in a named timeout.
func BoundedPoll(deadline time.Time, now func() time.Time, sleep func(time.Duration),
	try func(deadline time.Time) (at time.Time, apply func() (done bool, wait time.Duration))) Poll {
	var p Poll
	for {
		if !now().Before(deadline) {
			p.Why = fmt.Sprintf("timeout: the deadline passed after %d tries (%d answered after it, not counted)", p.Tries, p.Late)
			return p
		}
		p.Tries++
		at, apply := try(deadline)
		if at.IsZero() {
			at = now()
		}
		if at.After(deadline) {
			p.Late++
			continue
		}
		done, wait := apply()
		if done {
			p.OK = true
			return p
		}
		if left := deadline.Sub(now()); wait > left {
			wait = left
		}
		if wait > 0 {
			sleep(wait)
		}
	}
}
