package main_test

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// bootPassMarks keeps what the hundred-starts measure records of ONE volume's
// FIRST pass in ONE life of its holder: when it was entered, when it
// returned, with what, and a channel closed at that return. A volume has
// several lives in the measure (a boot, the cleanup start of the stopped
// volume, the base line's boot): begin starts a new one with a channel of its
// own, so a return never closes a channel twice.
type bootPassMarks struct {
	mu              sync.Mutex
	entered, exited time.Time
	err             error
	ret             chan struct{}
	closed          bool
}

// begin starts a new life: the last one's marks are forgotten.
func (m *bootPassMarks) begin() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entered, m.exited, m.err = time.Time{}, time.Time{}, nil
	m.ret, m.closed = make(chan struct{}), false
}

// enter marks a pass's entry; it reports whether this is the life's first.
func (m *bootPassMarks) enter() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.entered.IsZero() {
		return false
	}
	m.entered = time.Now()
	return true
}

// exit marks the first pass's return and closes this life's channel, once.
func (m *bootPassMarks) exit(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	m.exited, m.err, m.closed = time.Now(), err, true
	if m.ret != nil {
		close(m.ret)
	}
}

// returned is closed when this life's first pass returns.
func (m *bootPassMarks) returned() <-chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ret
}

func (m *bootPassMarks) done() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closed
}

func (m *bootPassMarks) result() (entered, exited time.Time, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.entered, m.exited, m.err
}

// THE TWO-LIFE CONTROL of the measure's bookkeeping:
// the stopped volume's first pass returns in its first life, and its
// cleanup start is a second life whose first pass returns too. The first
// form kept ONE channel for both and closed it twice: a panic on the path
// where everything went well. Here: three lives, each return closes its own
// life's channel, a second return in a life is ignored, and the marks of a
// life do not leak into the next.
func TestBlock12PassScheduleBootMarksSurviveSeveralLives(t *testing.T) {
	var m bootPassMarks
	cancelled := errors.New("cancelled by the stop")
	for life, want := range []error{cancelled, nil, nil} {
		m.begin()
		ret := m.returned()
		if m.done() {
			t.Fatalf("life %d: done before its pass", life)
		}
		select {
		case <-ret:
			t.Fatalf("life %d: its channel is closed before its pass returned (the last life's)", life)
		default:
		}
		if !m.enter() {
			t.Fatalf("life %d: its first pass is not taken for the first", life)
		}
		if m.enter() {
			t.Fatalf("life %d: a later pass is taken for the first", life)
		}
		m.exit(want)
		m.exit(errors.New("a later return")) // must not panic, must not replace the first
		select {
		case <-ret:
		default:
			t.Fatalf("life %d: its channel is not closed at the pass's return", life)
		}
		entered, exited, err := m.result()
		if !m.done() || err != want || entered.IsZero() || exited.Before(entered) {
			t.Fatalf("life %d: done=%t err=%v entered=%v exited=%v; want done, %v", life, m.done(), err, entered, exited, want)
		}
	}
}
