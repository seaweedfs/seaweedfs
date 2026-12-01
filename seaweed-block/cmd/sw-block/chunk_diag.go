package main

import (
	"fmt"
	"io"
)

// diagWriter writes a command's diagnostic lines best effort: one goroutine
// owns the writes, a line that finds the queue full is dropped, and printf
// never blocks. A slow stderr therefore never delays the work the lines
// describe, nor the decision of its answer. close joins the goroutine, so the
// command owns its writer to the end: nothing it queued is written beside the
// caller's own later writes, and a writer need not be safe for concurrent use.
type diagWriter struct {
	lines chan string
	done  chan struct{}
}

// diagQueue bounds the lines waiting for a slow stderr, and so how long close
// can take after the answer is decided (at most this many writes).
const diagQueue = 4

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

// close takes no more lines and waits until the queued ones are written.
func (d *diagWriter) close() {
	close(d.lines)
	<-d.done
}
