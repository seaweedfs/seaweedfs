package main

import (
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// diagWriter is a command's stderr, best effort: Write never blocks. One
// goroutine owns the writes to the real stderr, in order; a line that finds
// the queue full is dropped. A slow or stuck stderr therefore delays neither
// the work, nor its answer on stdout, nor the exit.
//
// close (after the answer is on stdout) waits at most diagDrain for the queued
// lines; a writer still stuck then is abandoned, and nothing more is written
// by the command: later lines and the rest of the queue are dropped. All of
// the command's stderr goes through one diagWriter, so its writes never
// overlap, and a stderr need not be safe for concurrent use.
type diagWriter struct {
	mu        sync.Mutex // orders Write against close
	closed    bool
	lines     chan []byte
	done      chan struct{}
	abandoned atomic.Bool
}

const diagQueue = 64

var diagDrain = 200 * time.Millisecond

func newDiagWriter(w io.Writer) *diagWriter {
	d := &diagWriter{lines: make(chan []byte, diagQueue), done: make(chan struct{})}
	go func() {
		defer close(d.done)
		for l := range d.lines {
			if !d.abandoned.Load() {
				_, _ = w.Write(l)
			}
		}
	}()
	return d
}

// Write queues p, or drops it when the queue is full or the writer is closed;
// it reports every byte written either way (a diagnostic is never an error).
func (d *diagWriter) Write(p []byte) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.closed {
		select {
		case d.lines <- append([]byte(nil), p...):
		default:
		}
	}
	return len(p), nil
}

// close takes no more lines, waits at most diagDrain for the queued ones, and
// then abandons a writer that is still stuck.
func (d *diagWriter) close() {
	d.mu.Lock()
	if !d.closed {
		d.closed = true
		close(d.lines)
	}
	d.mu.Unlock()
	t := time.NewTimer(diagDrain)
	defer t.Stop()
	select {
	case <-d.done:
	case <-t.C:
		d.abandoned.Store(true)
	}
}
