package storage

import (
	"strings"
	"sync/atomic"
	"testing"
)

// IDENTICAL BYTES UNDER THE TIMER: the record learns nothing new, yet the
// next timer tick cannot know that before its begin. Two forms:
//   - a guest rewrites a block with the bytes it holds: H passes P, the
//     chunk is dirty. The tick begins, uploads nothing, and commits the
//     unchanged image at H (one begin, one CAS: P moves to H).
//   - a chunk is marked with nothing written (H == P), as a BASE install
//     marks every chunk: the tick begins, compares, finds no change and ends
//     its session (one begin, one abort).
//
// Either way the tick moves P to H (finishCut) and its barrier took the
// dirty set, which only a failed cut returns: the ticks after it take the
// idle rule (idleTimerCut) and write NOTHING. An idle volume does not repeat
// two record writes on every tick.
func TestAbortPair_IdenticalBytesCostOneTickThenTheTimerIsSilent(t *testing.T) {
	count := func(ops []string, prefix string) (n int) {
		for _, op := range ops {
			if strings.HasPrefix(op, prefix) {
				n++
			}
		}
		return n
	}
	for _, c := range []struct {
		name               string
		begins, cas, abort int
		noop               bool
	}{
		{"the same bytes written again", 1, 1, 0, false},
		{"a chunk marked with nothing written", 1, 0, 1, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, f, l, w := precopyLayer(t, 0, 0)
			w.write(t, s, 1, 0x11)
			if _, err := l.Cut(ctTimeout(t)); err != nil {
				t.Fatal(err)
			}
			var barriers atomic.Int32
			l.testAfterBarrierSyncHook = func(uint64) { barriers.Add(1) }
			if c.noop {
				// Marking by hand is outside the record shadow's model of a
				// mutation (as in the other tests that set the marks).
				l.shadow = nil
				l.stMu.Lock()
				l.allDirty = true
				l.stMu.Unlock()
			} else {
				w.write(t, s, 1, 0x11)
			}
			mark := opCount(f)
			r, err := l.Cut(WithCutReason(ctTimeout(t), CutReasonPeriodic))
			if err != nil || r.Noop != c.noop {
				t.Fatalf("the first tick: noop=%v err=%v; want noop=%v and success", r.Noop, err, c.noop)
			}
			ops := opsFrom(f, mark)
			if count(ops, "begin") != c.begins || count(ops, "cas") != c.cas || count(ops, "abort") != c.abort || count(ops, "put") != 0 || barriers.Load() != 1 {
				t.Fatalf("the first tick wrote %v with %d barriers; want %d begin, %d CAS, %d abort, no upload, one barrier", ops, barriers.Load(), c.begins, c.cas, c.abort)
			}
			if sess := f.openSession(); sess != "" {
				t.Fatalf("session %q left open after the first tick", sess)
			}
			for tick := 1; tick <= 3; tick++ {
				mark, before := opCount(f), barriers.Load()
				r, err := l.Cut(WithCutReason(ctTimeout(t), CutReasonPeriodic))
				if err != nil || !r.Noop {
					t.Fatalf("idle tick %d: noop=%v err=%v; want a no-op", tick, r.Noop, err)
				}
				if ops := opsFrom(f, mark); len(ops) != 0 || barriers.Load() != before {
					t.Fatalf("idle tick %d wrote %v and took %d barriers; want nothing (a dirty mark or P left behind repeats the record writes on every tick)", tick, ops, barriers.Load()-before)
				}
			}
		})
	}
}
