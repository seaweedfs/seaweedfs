package frontend

import "sync"

// FaultGate stands before every answer to a guest, and before every write of the
// volume's record. A disk fault closes it for good; an answer that waits there goes on when the fault is written down. The zero value
// is an open gate; a nil one is open for ever.
type FaultGate struct {
	mu     sync.Mutex
	closed bool
	told   chan struct{} // made by the closing, closed by Told
	done   bool
	held   bool
}

// Give is the look and the giving out of one answer in one step: after a true the
// answer counts as given, whenever its bytes go out. A write of the record is given
// out the same way. Nobody waits in it.
func (g *FaultGate) Give() bool { return !g.Closed() }

// Closed: a disk fault was met. Whether it is written down is not said.
func (g *FaultGate) Closed() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closed
}

// Close: from its return on no answer is given out.
func (g *FaultGate) Close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.closed {
		g.closed, g.told = true, make(chan struct{})
	}
}

// Told ends the waiting: the fault is written down, or (false) it is not known
// to be. The first call stands. It closes the gate, if nobody has.
func (g *FaultGate) Told(held bool) {
	g.Close()
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.done {
		g.done, g.held = true, held
		close(g.told)
	}
}

// Wait waits at the closed gate for Told. held: the fault may be named now.
func (g *FaultGate) Wait() (held bool) {
	g.mu.Lock()
	told := g.told
	g.mu.Unlock()
	<-told
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.held
}
