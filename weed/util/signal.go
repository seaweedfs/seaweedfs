package util

// Signal wakes every waiter at once, like sync.Cond's Broadcast, but waiters
// get a channel they can select on with a context or a timer. It has no lock
// of its own: Wait and Broadcast run under the lock guarding what is waited
// for, and the channel is received from after that lock is released. The zero
// value is ready to use.
type Signal struct {
	ch chan struct{}
}

// Wait returns a channel the next Broadcast closes.
func (s *Signal) Wait() <-chan struct{} {
	if s.ch == nil {
		s.ch = make(chan struct{})
	}
	return s.ch
}

// Broadcast wakes everyone who called Wait since the last Broadcast.
func (s *Signal) Broadcast() {
	if s.ch != nil {
		close(s.ch)
		s.ch = nil
	}
}
