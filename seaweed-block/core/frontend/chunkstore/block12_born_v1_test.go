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
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A named volume's record is born at version 1:
// the capability to commit by change is a fact of the volume's own
// records, from its create.

// (the create's two writes split and replayed by the ordinary create, is
// gone with its class: a named volume's create is ONE exclusive create of its
// record; block12_named_create_test.go.)

// The sequence AT THE LAYER (no
// process, no master, no Start): a named volume whose first
// cut dies after an object LANDED, reattached on the same disk at level 1 and
// at level 0: the attach gate admits it, the next cut commits in a FRESH
// session (no name of the dead session in the new record), and the cleaner
// removes the landed orphan. The process-level kill with the master up and
// down is not proven here.
func TestNamedVolumeKilledInItsFirstCutRestarts(t *testing.T) {
	for _, level := range []uint8{1, 0} {
		t.Run(map[uint8]string{1: "master up", 0: "master down"}[level], func(t *testing.T) {
			lh, s, l, r := namedLayerHost(t)
			unbind := r.BindHead(lh.head())
			w := map[uint32][]byte{}
			for c := uint32(0); c < 4; c++ {
				w[c*lrChunkBlocks+5] = block(byte(0xA0 + c))
			}
			writeSync(t, s, w)
			var mu sync.Mutex
			sent := map[string]bool{}
			lh.ff.failCreate = func(p string) error {
				if strings.Contains(p, "/"+layout.PoolDir+"/") {
					mu.Lock()
					defer mu.Unlock()
					if len(sent) >= 1 {
						return errors.New("the holder is killed")
					}
					sent[path.Base(p)] = true
				}
				return nil
			}
			attempt, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, err := l.Cut(attempt)
			cancel()
			lh.ff.failCreate = nil
			if err == nil {
				t.Fatal("the killed first cut reported success")
			}
			unbind()
			_ = l.Close() // the process is gone
			_ = s.Close()
			h := lh.head()
			if h.Current == nil || *h.Current != layout.EmptyRoot {
				t.Fatalf("the first cut committed: %+v", h)
			}
			s, l, r = lh.attachLevel("v.bin", false, false, level)
			defer func() { _ = l.Close(); _ = s.Close() }()
			defer r.BindHead(lh.head())()
			cutUntilDone(t, l)
			if h := lh.head(); h.Current == nil || h.Activity.Kind != layout.ActIdle {
				t.Fatalf("after the restart the next cut did not commit: %+v", h)
			}
			poolDirs(t, lh.ff, lh.v) // a real filer lists the shard directories; the fake keeps entries only
			st, _ := lh.cat.Store(lh.v)
			mu.Lock()
			var orphans []layout.ChunkName
			for name := range sent {
				n, err := layout.ParseChunkName(name)
				if err != nil {
					t.Fatal(err)
				}
				orphans = append(orphans, n)
			}
			mu.Unlock()
			if len(orphans) == 0 {
				t.Fatal("no object of the dead session landed: nothing to prove")
			}
			for _, n := range orphans {
				if !present(t, st, n) {
					t.Fatalf("the dead session's object %s did not land", n)
				}
			}
			cur, err := r.GetHead(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			for idx, ref := range cur.Chunks {
				if g := objectOf(t, ref).SessionGen; g <= orphans[0].SessionGen {
					t.Fatalf("chunk %d names session g%d; the dead session was g%d: the restart must commit in a fresh session", idx, g, orphans[0].SessionGen)
				}
			}
			if _, err := lh.cat.CleanNamed(context.Background(), lh.v); err != nil {
				t.Fatal(err)
			}
			for _, n := range orphans {
				if present(t, st, n) {
					t.Fatalf("the dead session's landed object %s survived the cleaning", n)
				}
			}
			_ = storage.ChunkRef{}
		})
	}
}
