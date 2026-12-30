package chunkstore

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A process that writes the record no more sends no write a second time: not the
// commit whose answer was lost, not the cancel of such a detach, and not a commit
// that the store refused because somebody else wrote beside it. The leave ends at
// each call to the store, one after the other. What was sent before stays unknown,
// what was never sent is not committed.
func TestNoSecondSendingWithoutLeave(t *testing.T) {
	ctx := context.Background()
	lost := errors.New("connection reset: the write is lost")
	for _, c := range []struct {
		name    string
		first   error // the answer to the first commit
		before  func(storage.ChunkLayer) error
		do      func(storage.ChunkLayer) error
		unknown bool // it was sent before, and nobody knows
	}{
		{"the commit again", lost,
			func(l storage.ChunkLayer) error { return second(l.Cut(ctx)) },
			func(l storage.ChunkLayer) error { return second(l.Cut(ctx)) }, true},
		{"the cancel of a detach", lost,
			func(l storage.ChunkLayer) error { return second(l.Detach(ctx)) },
			func(l storage.ChunkLayer) error { _, _, err := l.SettleDetach(ctx); return err }, true},
		{"the retry in one commit", ErrPrecondition, nil,
			func(l storage.ChunkLayer) error { return second(l.Cut(ctx)) }, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			sentAgain, held := 0, 0
			for at := 0; ; at++ { // 0: the control; 1: before the first call
				if at > 300 {
					t.Fatal("NOT VALID: the calls have no end")
				}
				lh, w, l := c1Layer(t)
				var calls, late, commits int // under ff.mu, or with nobody beside
				gone, armed, answered := false, c.before == nil, false
				w.LayoutRemote.st.(*LayoutStore).recordLeave = func() bool { return !gone }
				end := func() {
					if armed && (c.unknown || answered) {
						if calls++; calls == at-1 {
							gone = true
						}
					}
				}
				lh.ff.afterLookup = func(string) { end() }
				lh.ff.failUpdate = func(p string) error {
					if !strings.HasSuffix(p, "/HEAD") {
						return nil
					}
					if gone {
						late++
					}
					if w.inCAS.Load() {
						if commits++; commits == 1 {
							answered = true
							return c.first
						}
					}
					end() // this one took its leave before
					return nil
				}
				if c.before != nil {
					if err := c.before(l); err == nil || commits != 1 {
						t.Fatalf("setup: the write whose answer was lost: %v, %d sent", err, commits)
					}
					armed = true
				}
				if at == 1 && c.unknown {
					gone = true
				}
				err := c.do(l)
				if at == 0 {
					if err != nil || commits != 2 {
						t.Fatalf("the control: %v, %d sent; want the second one", err, commits)
					}
					continue
				}
				if !gone && calls < at-1 {
					break
				}
				if late != 0 {
					t.Errorf("the leave ends at call %d: %d record writes were sent after it", at-1, late)
				}
				if commits == 2 {
					if sentAgain++; sentAgain == 2 {
						break // every later call comes after the second sending too
					}
					continue
				}
				held++
				if unknown := errors.Is(err, storage.ErrChunkCASOutcomeUnknown); err == nil || unknown != c.unknown {
					t.Errorf("the leave ends at call %d: %v; want it unknown: %t", at-1, err, c.unknown)
				}
				if c.unknown { // and it stays so
					if err := c.do(l); !errors.Is(err, storage.ErrChunkCASOutcomeUnknown) || late != 0 {
						t.Errorf("the leave ends at call %d, once more: %v, %d sent", at-1, err, late)
					}
				}
			}
			t.Logf("%d places: %d with the second sending before the end, %d without one", sentAgain+held, sentAgain, held)
			if held == 0 && !t.Failed() {
				t.Error("NOT VALID: the second sending was never held back")
			}
		})
	}
}

func second[T any](_ T, err error) error { return err }
