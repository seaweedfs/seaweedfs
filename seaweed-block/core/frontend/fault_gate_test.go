package frontend

import (
	"sync"
	"sync/atomic"
	"testing"
)

// The closing and the answers have one order: an answer is given out before the
// closing returns, or not at all.
func TestNoAnswerIsGivenOutAfterTheClosing(t *testing.T) {
	for range 200 {
		var g FaultGate
		var closed atomic.Bool
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				for range 100 {
					was := closed.Load()
					if g.Give() && was {
						t.Error("an answer was given out after the closing had returned")
						return
					}
				}
			})
		}
		g.Close()
		closed.Store(true)
		if g.Give() {
			t.Error("the closed gate gave an answer out")
		}
		wg.Wait()
		if t.Failed() {
			return
		}
	}
}
