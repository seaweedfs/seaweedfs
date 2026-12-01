package main

import (
	"fmt"
	"io"
	"time"
)

// diagWriter writes a command's diagnostic lines best effort: one goroutine
// owns the writes, a line that finds the queue full is dropped, and printf
// never blocks. A slow or stuck stderr therefore never delays the work the
// lines describe, nor its answer.
type diagWriter struct {
	lines chan string
	done  chan struct{}
}

// diagQueue is how many lines may wait for a slow stderr; diagDrain is how
// long close waits for them once the command's answer is decided.
const diagQueue = 64

var diagDrain = 200 * time.Millisecond

func newDiagWriter(w io.Writer) *diagWriter {
	d := &diagWriter{lines: make(chan string, diagQueue), done: make(chan struct{})}
	go func() {
		defer close(d.done)
		for l := range d.lines {
			_, _ = io.WriteString(w, l)
		}
	}()
	return d
}

// printf queues one line, or drops it when the queue is full.
func (d *diagWriter) printf(format string, args ...any) {
	select {
	case d.lines <- fmt.Sprintf(format, args...):
	default:
	}
}

// close takes no more lines and waits at most diagDrain for the queued ones.
// A writer still stuck after that finishes on its own; the stderr it writes
// to must then be safe for concurrent use (os.Stderr is).
func (d *diagWriter) close() {
	close(d.lines)
	t := time.NewTimer(diagDrain)
	defer t.Stop()
	select {
	case <-d.done:
	case <-t.C:
	}
}
