package chunkstore

import (
	"context"
	"errors"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// WHEN A FAILED ATTEMPT's OBJECTS LEAVE THE STORE, with every object PUT
// refused after the first of each attempt (a full store). Attempt A sends
// one object and fails; attempt B's begin writes A's rollback (A ended),
// sends one object and fails: the engine's abort only sets flags in memory,
// so B's session stays OPEN on the record. The cleaning then deletes A's
// object (an ENDED session's orphan needs no PUT) and RETAINS B's (an open
// session is excluded). Once B's rollback is written (the next HEAD read),
// the next cleaning deletes B's object too.
func TestBlock12CleaningFreesEndedFailedSendsAndKeepsAnOpenOne(t *testing.T) {
	ctx := context.Background()
	lh, s, l, r := namedLayerHost(t)
	defer func() { _ = l.Close(); _ = s.Close() }()
	unbind := r.BindHead(lh.head())
	defer unbind()
	w := map[uint32][]byte{}
	for c := uint32(0); c < 4; c++ {
		w[c*lrChunkBlocks+5] = block(byte(0xC0 + c))
	}
	writeSync(t, s, w)
	var mu sync.Mutex
	var sent []string // object names, in order
	allowed := 0
	lh.ff.mu.Lock()
	lh.ff.failCreate = func(p string) error {
		if i := strings.Index(p, "/"+layout.PoolDir+"/"); i >= 0 && strings.Contains(p[i+len(layout.PoolDir)+2:], "/") { // a chunk object, not a shard directory
			mu.Lock()
			defer mu.Unlock()
			if allowed == 0 {
				return errors.New("store full")
			}
			allowed--
			sent = append(sent, path.Base(p))
		}
		return nil
	}
	lh.ff.mu.Unlock()
	attempt := func(what string) layout.ChunkName {
		t.Helper()
		mu.Lock()
		allowed = 1
		n := len(sent)
		mu.Unlock()
		actx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, err := l.Cut(actx)
		cancel()
		if err == nil {
			t.Fatalf("attempt %s committed; want it refused after one object", what)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(sent) != n+1 {
			t.Fatalf("attempt %s sent %d objects; want exactly one", what, len(sent)-n)
		}
		name, err := layout.ParseChunkName(sent[n])
		if err != nil {
			t.Fatal(err)
		}
		return name
	}
	a := attempt("A")
	b := attempt("B")
	if b.SessionGen <= a.SessionGen {
		t.Fatalf("attempt B sent under g%d, A under g%d; want B in a newer session", b.SessionGen, a.SessionGen)
	}
	if h := lh.head(); h.Activity.Kind != layout.ActSnap {
		t.Fatalf("after B HEAD shows %+v; want B's session still open (the abort is in memory only)", h.Activity)
	}
	st, err := lh.cat.Store(lh.v)
	if err != nil {
		t.Fatal(err)
	}
	clean := func() {
		t.Helper()
		poolDirs(t, lh.ff, lh.v)
		if _, err := lh.cat.CleanNamed(ctx, lh.v); err != nil {
			t.Fatal(err)
		}
	}
	clean()
	if present(t, st, a) {
		t.Fatalf("the ENDED session's object %s survived the cleaning with PUTs refused", a)
	}
	if !present(t, st, b) {
		t.Fatalf("the OPEN session's object %s was deleted; want it kept until its rollback", b)
	}
	if _, err := r.GetHead(ctx); err != nil { // writes B's owed rollback
		t.Fatal(err)
	}
	if h := lh.head(); h.Activity.Kind != layout.ActIdle {
		t.Fatalf("after the HEAD read HEAD shows %+v; want B rolled back", h.Activity)
	}
	clean()
	if present(t, st, b) {
		t.Fatalf("B's object %s survived the cleaning after its rollback", b)
	}
}
