package iscsi

import (
	"sync"
	"time"
)

// sessionEndWait bounds how long a login waits for the earlier session of its
// initiator port to end. It is less than the login timeout of Linux, 15 s, so
// that the initiator gets an answer.
const sessionEndWait = 10 * time.Second

// initiatorPort is the initiator's end of a session (RFC 7143 4.4.1).
type initiatorPort struct {
	name string
	isid [6]byte
}

// initiatorPorts has the Normal session of each initiator port.
//
// A port has one session. An initiator that lost its connection logs in again as
// the same port, sends the commands without an answer again, and goes on. What the
// target still has of the old session must not reach the volume after that: an old
// write would replace a newer one that has its status. So the new login ends the
// old session before it is answered (RFC 7143 6.3.5).
//
// This holds for an initiator that logs in again with the same ISID, as Linux
// does. libiscsi takes a new ISID for each login: its old session ends when its
// own connection does, and this does not cover it.
//
// With oneHost, the sessions are all of one initiator name: another host is refused
// while there is one, and two hosts never write to the volume at the same time.
type initiatorPorts struct {
	oneHost bool

	wait  time.Duration // how long a login waits for the earlier session
	mu    sync.Mutex
	ports map[initiatorPort]*portState
}

type portState struct {
	has  *portSession // the session with the port; it may be ending
	next *portSession // the one login that waits for it, or nil
}

type portSession struct {
	end  func()    // cancels the commands and closes the connection
	turn chan bool // to a login that waits: the port is its own, or never will be
}

// take is called by the login of a session, and end ends that session. It ends the
// session that has the port and waits until that has no command left. It returns
// false when the login is to be refused: another host has the volume, and holder
// is its name; the wait is over; or the next login of the port has taken the place
// of this one. The earlier session keeps the port until its last command has
// ended. leave is to be called after the last command.
func (p *initiatorPorts) take(port initiatorPort, end func()) (leave func(), holder string, ok bool) {
	s := &portSession{end: end, turn: make(chan bool, 1)}
	leave = func() { p.leave(port) }
	p.mu.Lock()
	if p.oneHost {
		for other := range p.ports {
			if other.name != port.name {
				p.mu.Unlock()
				return nil, other.name, false
			}
		}
	}
	state := p.ports[port]
	if state == nil {
		if p.ports == nil {
			p.ports = make(map[initiatorPort]*portState)
		}
		p.ports[port] = &portState{has: s}
		p.mu.Unlock()
		return leave, "", true
	}
	if state.next != nil {
		state.next.turn <- false
	}
	state.next = s
	before := state.has
	p.mu.Unlock()

	before.end()
	limit := time.NewTimer(p.wait)
	defer limit.Stop()
	select {
	case ok = <-s.turn:
	case <-limit.C:
		p.mu.Lock()
		waiting := state.next == s
		if waiting {
			state.next = nil
		}
		p.mu.Unlock()
		if !waiting {
			ok = <-s.turn // decided as the time ran out
		}
	}
	if !ok {
		return nil, "", false
	}
	return leave, "", true
}

// leave gives the port to the login that waits for it, if there is one.
func (p *initiatorPorts) leave(port initiatorPort) {
	p.mu.Lock()
	defer p.mu.Unlock()
	state := p.ports[port]
	if state.next == nil {
		delete(p.ports, port)
		return
	}
	state.has, state.next = state.next, nil
	state.has.turn <- true
}
