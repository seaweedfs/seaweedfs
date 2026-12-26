package layout

import "time"

// Release stops the binding (Stop) and waits up to bound for its settlement
// to end. joined reports that it ended within bound; otherwise Release only
// returns control: Stop has blocked new admissions, and ended closes when
// the settlement ends. The timer proves no exclusion.
func (b *Binding) Release(bound time.Duration) (ended <-chan struct{}, joined bool) {
	ended = b.Stop()
	t := time.NewTimer(bound)
	defer t.Stop()
	select {
	case <-ended:
		return ended, true
	case <-t.C:
		return ended, false
	}
}
