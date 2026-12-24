package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/hostlimit"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// THE NAMED CLEANING PROGRESSES PAST ITS WINDOW (INV-MAINTENANCE-NO-PROGRESS-001
// for an object-named volume). The REAL provider runs the REAL maintenance
// pass (retention, then the named cleaning) under its one-minute inactivity
// window, on an in-memory store that answers slowly. Each completed root or
// segment read, listing page and delete is a step of the finite pass, so a
// pass that keeps completing steps is never cut off, however long it runs;
// a pass that completes none for a window still ends no_progress. Time is the
// bubble's (testing/synctest): minutes pass in milliseconds.

// slowNamedStore is the in-memory store with the requests under the volume
// objects directory slowed or held. Delays end early when the caller gives
// up (its context ends).
type slowNamedStore struct {
	*chunkstore.MemFiler
	objects string

	mu        sync.Mutex
	on        bool
	read      time.Duration // each object read (a root or a segment)
	list      time.Duration // each listing page
	del       time.Duration // each object delete
	hangAt    int           // the delete with this number (from 1) waits until its caller gives up
	stopped   bool          // set by the test the moment the stop or detach returns
	sent      int           // deletes sent to the store
	lateSent  int           // deletes sent after stopped
	deletes   int           // deletes done
	first     time.Time     // the first delete's start
	firstDone time.Time     // the first delete done
	lastDone  time.Time     // the last delete done
}

func (s *slowNamedStore) slowed(dir string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.on && strings.HasPrefix(dir, s.objects)
}

func wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

func (s *slowNamedStore) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if s.slowed(dir) {
		if err := wait(ctx, s.read); err != nil {
			return nil, err
		}
	}
	return s.MemFiler.LookupEntry(ctx, dir, name)
}

func (s *slowNamedStore) ListEntries(ctx context.Context, dir, prefix, startAfter string, limit uint32) ([]*filerpb.Entry, error) {
	if s.slowed(dir) {
		if err := wait(ctx, s.list); err != nil {
			return nil, err
		}
	}
	return s.MemFiler.ListEntries(ctx, dir, prefix, startAfter, limit)
}

func (s *slowNamedStore) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	if !s.slowed(dir) {
		return s.MemFiler.DeleteEntry(ctx, dir, name, expected)
	}
	s.mu.Lock()
	s.sent++
	if s.stopped {
		s.lateSent++
	}
	if s.first.IsZero() {
		s.first = time.Now()
	}
	hang := s.hangAt > 0 && s.deletes+1 == s.hangAt
	s.mu.Unlock()
	if hang {
		<-ctx.Done()
		return ctx.Err()
	}
	if err := wait(ctx, s.del); err != nil {
		return err
	}
	err := s.MemFiler.DeleteEntry(ctx, dir, name, expected)
	if err == nil {
		s.mu.Lock()
		s.deletes++
		if s.firstDone.IsZero() {
			s.firstDone = time.Now()
		}
		s.lastDone = time.Now()
		s.mu.Unlock()
	}
	return err
}

// namedProgress is one named volume whose first life left garbage: cuts each
// replacing the same chunk. Its image is then a chunk, a segment and a root.
type namedProgress struct {
	ctx     context.Context
	mf      *chunkstore.MemFiler
	raw     *chunkstore.BCatalog
	res     chunkstore.NamedCreateResult
	id      string
	root    string
	objects string
	last    byte // block 0 holds this byte after the last cut
}

// namedPass is what the test saw of the passes of one life.
type namedPass struct {
	mu     sync.Mutex
	starts []time.Time
	ends   chan error
}

func (np *namedPass) started() (time.Time, int) {
	np.mu.Lock()
	defer np.mu.Unlock()
	if len(np.starts) == 0 {
		return time.Time{}, 0
	}
	return np.starts[0], len(np.starts)
}

func newNamedProgress(t *testing.T, cuts int) *namedProgress {
	t.Helper()
	const spread = 30 * time.Second
	id := ""
	for i := 0; i < 100000 && id == ""; i++ {
		c := fmt.Sprintf("agent-%d", i)
		if hostlimit.Phase(c+":maintenance", spread) < 300*time.Millisecond && hostlimit.Phase(c+":maintenance", time.Hour) > 10*time.Minute {
			id = c
		}
	}
	ctx := context.Background()
	mf := chunkstore.NewMemFiler()
	raw, err := chunkstore.NewBCatalog(mf, mf.Blobs(), "/sched")
	if err != nil {
		t.Fatal(err)
	}
	res, err := raw.CreateNamed(ctx, id, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	np := &namedProgress{ctx: ctx, mf: mf, raw: raw, res: res, id: id, root: t.TempDir(), objects: "/sched/" + layout.NamedObjectsDir}
	p, pass := np.start(t, mf, 1)
	if err := np.recv(t, pass, "the first life's first pass"); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= cuts; i++ {
		np.cut(t, p, byte(i))
	}
	np.stop(t, p)
	if g := np.garbage(t); g < 3*(cuts-1) {
		t.Fatalf("setup: the first life left %d objects of garbage; want at least %d", g, 3*(cuts-1))
	}
	return np
}

func (np *namedProgress) cut(t *testing.T, p *durable.DurableProvider, b byte) {
	t.Helper()
	if _, err := p.Backend(np.id).Write(np.ctx, 0, bytes.Repeat([]byte{b}, 4096)); err != nil {
		t.Fatal(err)
	}
	if err := p.Backend(np.id).Sync(np.ctx); err != nil {
		t.Fatal(err)
	}
	cut, err := p.AdmitManualCut(np.ctx, np.id, 0, fmt.Sprintf("p-%d", b))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cut(np.ctx); err != nil {
		t.Fatalf("cut %d: %v", b, err)
	}
	np.last = b
}

// start opens the volume by name on the store f with the REAL maintenance
// pass. walks is how many times one pass runs the real step (2: the same
// finite walk replayed inside one pass).
func (np *namedProgress) start(t *testing.T, f chunkstore.Filer, walks int) (*durable.DurableProvider, *namedPass) {
	t.Helper()
	cat, err := chunkstore.NewBCatalog(f, np.mf.Blobs(), "/sched")
	if err != nil {
		t.Fatal(err)
	}
	real := newChunkMaintenance(cat, np.res.Ref, func(context.Context) (layoutCleaner, error) { return nil, errors.New("not a named volume") }, true, time.Now)
	pass := &namedPass{ends: make(chan error, 16)}
	cfg := durable.ProviderConfig{
		Impl: durable.ImplWALStoreChunk, StorageRoot: np.root, NumBlocks: 64, BlockSize: 4096, ChunkBlocks: 4, ChunkHolder: "s1/r1",
		ChunkEndpoint:      layout.Endpoint{Data: "127.0.0.1:3260", Control: "127.0.0.1:3261"},
		ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(np.res.Ref) },
		ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
			return chunkstore.NewLayoutRemote(cat, np.res.Ref, me)
		},
		ChunkMaintenanceInterval: time.Hour, ChunkMaintenanceTimeout: time.Minute, ChunkStagger: true,
		ChunkCaptureIntervalSet: true, // background capture OFF: the test makes every cut
		ChunkMaintenance: func(c context.Context, vol string) error {
			pass.mu.Lock()
			pass.starts = append(pass.starts, time.Now())
			pass.mu.Unlock()
			var err error
			for i := 0; i < walks && err == nil; i++ {
				err = real(c, vol)
			}
			select {
			case pass.ends <- err:
			default:
			}
			return err
		},
	}
	p, err := durable.NewDurableProvider(cfg, scheduleView{np.id})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.EnsureStorage(np.id); err != nil {
		t.Fatal(err)
	}
	_, h, err := np.raw.OpenNamed(np.ctx, np.id)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.OpenAt(np.ctx, np.id, layout.At{VolumeID: np.res.Ref.ID, Gen: h.Gen}); err != nil {
		t.Fatalf("the start by name: %v", err)
	}
	return p, pass
}

func (np *namedProgress) recv(t *testing.T, pass *namedPass, what string) error {
	t.Helper()
	select {
	case err := <-pass.ends:
		synctest.Wait() // the provider records the pass's status after the step returns
		return err
	case <-time.After(30 * time.Minute):
		t.Fatalf("%s: not within 30 min", what)
		return nil
	}
}

// until waits, in steps of a second of bubble time, for cond; at most 10 min.
func until(t *testing.T, what string, cond func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	if err := waits.Poll(ctx, what, time.Second, func(context.Context) (bool, error) { return cond(), nil }); err != nil {
		t.Fatal(err)
	}
}

func (np *namedProgress) stop(t *testing.T, p *durable.DurableProvider) time.Duration {
	t.Helper()
	t0 := time.Now()
	if verdict, _, err := p.StopCutVolume(np.ctx, np.id); err != nil {
		t.Fatalf("the polite stop's cut: %v (%v)", err, verdict)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return time.Since(t0)
}

// garbage is what the store holds beyond the image (a chunk, a segment, a root).
func (np *namedProgress) garbage(t *testing.T) int {
	t.Helper()
	return storedObjects(t, np.mf, np.objects) - 3
}

// clean: the unreachable are gone and the reachable kept (the image reads back from a cold reader).
func (np *namedProgress) clean(t *testing.T) {
	t.Helper()
	if g := np.garbage(t); g != 0 {
		t.Fatalf("the store still holds %d objects of garbage", g)
	}
	if got := coldBlock0(t, np.ctx, np.raw, np.id); !bytes.Equal(got, bytes.Repeat([]byte{np.last}, 4096)) {
		t.Fatal("the image does not read back whole from a cold reader")
	}
}

func lastPassError(t *testing.T, p *durable.DurableProvider) string {
	t.Helper()
	last, _ := maintenanceJSON(t, p)["lastPass"].(map[string]any)
	s, _ := last["error"].(string)
	return s
}

// (1) Over a minute of reads and listing before the first delete: each read
// and each listing page takes 15 s. The pass completes, the garbage is gone
// and the image is kept.
func TestBlock12NamedCleanReadsAndListingPastTheWindowComplete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		np := newNamedProgress(t, 6)
		slow := &slowNamedStore{MemFiler: np.mf, objects: np.objects, on: true, read: 15 * time.Second, list: 15 * time.Second}
		p, pass := np.start(t, slow, 1)
		defer p.Close()
		err := np.recv(t, pass, "the slow pass")
		start, _ := pass.started()
		slow.mu.Lock()
		first := slow.first
		slow.mu.Unlock()
		before := first.Sub(start)
		if first.IsZero() {
			before = 0 // no delete was made
		}
		t.Logf("the pass: %v; from its start to its first delete %v (window 1m); status error %q", err, before, lastPassError(t, p))
		if err != nil {
			t.Fatalf("a pass that completed a read or a listing page every 15 s ended with %v", err)
		}
		if before <= time.Minute {
			t.Fatalf("fixture: the first delete came %v after the pass's start; the row needs more than the window", before)
		}
		np.clean(t)
	})
}

// (2) Over a minute of deletes alone: each delete takes 2 s.
func TestBlock12NamedCleanDeletesPastTheWindowComplete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		np := newNamedProgress(t, 25)
		slow := &slowNamedStore{MemFiler: np.mf, objects: np.objects, on: true, del: 2 * time.Second}
		p, pass := np.start(t, slow, 1)
		defer p.Close()
		err := np.recv(t, pass, "the slow pass")
		slow.mu.Lock()
		removal, n := slow.lastDone.Sub(slow.first), slow.deletes
		slow.mu.Unlock()
		t.Logf("the pass: %v; %d deletes over %v (window 1m); status error %q", err, n, removal, lastPassError(t, p))
		if err != nil {
			t.Fatalf("a pass that completed a delete every 2 s ended with %v", err)
		}
		if removal <= time.Minute {
			t.Fatalf("fixture: the deletes took %v; the row needs more than the window", removal)
		}
		np.clean(t)
	})
}

// (3) No step for a window still ends no_progress: (a) after a minute and
// more of deletes, one delete hangs: the pass ends no_progress one window
// after the last delete done, with every delete before it made; (b) the
// same finite walk run twice in one pass: the replay's steps repeat
// positions already passed, so they renew nothing, and the pass ends
// no_progress although the replay answers every request.
func TestBlock12NamedCleanNoStepForAWindowEndsNoProgress(t *testing.T) {
	t.Run("a-hung-delete", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			np := newNamedProgress(t, 25)
			slow := &slowNamedStore{MemFiler: np.mf, objects: np.objects, on: true, del: 2 * time.Second, hangAt: 40}
			p, pass := np.start(t, slow, 1)
			defer p.Close()
			err := np.recv(t, pass, "the hung pass")
			ended := time.Now()
			slow.mu.Lock()
			n, lastDone := slow.deletes, slow.lastDone
			slow.mu.Unlock()
			status := lastPassError(t, p)
			t.Logf("the pass: %v; %d deletes, the last done %v before the end; status error %q", err, n, ended.Sub(lastDone), status)
			if n != 39 {
				t.Fatalf("%d deletes were made before the pass ended; want the 39 before the hung one", n)
			}
			if !strings.Contains(status, "no_progress") || err == nil {
				t.Fatalf("the hung pass ended with %v (status %q); want no_progress", err, status)
			}
			if d := ended.Sub(lastDone); d < time.Minute || d > time.Minute+5*time.Second {
				t.Fatalf("the hung pass ended %v after its last step; want one window", d)
			}
		})
	})
	t.Run("a-repeated-walk", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			np := newNamedProgress(t, 6)
			slow := &slowNamedStore{MemFiler: np.mf, objects: np.objects, on: true, read: 13 * time.Second, list: 13 * time.Second}
			p, pass := np.start(t, slow, 2)
			defer p.Close()
			err := np.recv(t, pass, "the replayed pass")
			status := lastPassError(t, p)
			t.Logf("the pass: %v; status error %q; garbage left %d", err, status, np.garbage(t))
			if g := np.garbage(t); g != 0 {
				t.Fatalf("the first walk did not finish: %d objects of garbage left", g)
			}
			if !strings.Contains(status, "no_progress") || err == nil {
				t.Fatalf("a replayed walk renewed the window: the pass ended with %v (status %q); want no_progress", err, status)
			}
		})
	})
}

// (4) A stop, a detach and a plain detach during a long pass (past the
// window, deletes still running) return promptly; the pass is joined before
// they return; no delete is sent after.
func TestBlock12NamedCleanStopAndDetachDuringALongPass(t *testing.T) {
	for _, how := range []string{"stop", "detach", "detach-plain"} {
		t.Run(how, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				np := newNamedProgress(t, 25)
				slow := &slowNamedStore{MemFiler: np.mf, objects: np.objects, on: true, del: 2 * time.Second}
				p, pass := np.start(t, slow, 1)
				closed := false
				defer func() {
					if !closed {
						p.Close()
					}
				}()
				until(t, "70 s into the pass", func() bool {
					start, _ := pass.started()
					return !start.IsZero() && time.Since(start) >= 70*time.Second
				})
				select {
				case err := <-pass.ends:
					t.Fatalf("the pass ended (%v) before %s: it was not long", err, how)
				default:
				}
				t0 := time.Now()
				switch how {
				case "stop":
					if verdict, _, err := p.StopCutVolume(np.ctx, np.id); err != nil {
						t.Fatalf("the stop's cut: %v (%v)", err, verdict)
					}
				case "detach":
					if _, _, err := p.DetachVolume(np.ctx, np.id); err != nil {
						t.Fatalf("detach: %v", err)
					}
				case "detach-plain":
					if _, _, err := p.DetachVolumePlain(np.ctx, np.id); err != nil {
						t.Fatalf("plain detach: %v", err)
					}
				}
				took := time.Since(t0)
				slow.mu.Lock()
				slow.stopped = true
				slow.mu.Unlock()
				var passErr error
				select {
				case passErr = <-pass.ends:
				default:
					t.Fatalf("%s returned while the pass was still running: it was not joined", how)
				}
				slow.mu.Lock()
				made := slow.deletes
				slow.mu.Unlock()
				closed = true
				if err := p.Close(); err != nil {
					t.Fatalf("close: %v", err)
				}
				// Close joined the loop: with every goroutine of the bubble at rest, nothing is left to send a delete.
				synctest.Wait()
				lateSent := func() bool { slow.mu.Lock(); defer slow.mu.Unlock(); return slow.lateSent > 0 }
				if err := waits.Absent(np.ctx, "a delete sent after "+how, waits.MaxAbsent, lateSent); err != nil {
					t.Fatal(err)
				}
				slow.mu.Lock()
				late := slow.lateSent
				slow.mu.Unlock()
				t.Logf("%s during the pass: %v; the pass ended with %v after %d deletes; %d deletes sent after", how, took, passErr, made, late)
				if took > namedStopLimit {
					t.Fatalf("%s took %v with a pass running; its bound is %v", how, took, namedStopLimit)
				}
				if passErr == nil {
					t.Fatalf("the pass %s cancelled returned success", how)
				}
				if late != 0 {
					t.Fatalf("%d deletes were sent after %s returned", late, how)
				}
			})
		})
	}
}

// (5) A cut that commits during a long pass: the pass's garbage was derived
// before its first delete, from the record it read; none of the cut's
// objects is deleted, and its image reads back after the pass.
func TestBlock12NamedCleanACutDuringALongPassKeepsItsObjects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		np := newNamedProgress(t, 25)
		slow := &slowNamedStore{MemFiler: np.mf, objects: np.objects, on: true, del: 2 * time.Second}
		p, pass := np.start(t, slow, 1)
		defer p.Close()
		until(t, "70 s into the deletes", func() bool {
			slow.mu.Lock()
			defer slow.mu.Unlock()
			return !slow.first.IsZero() && time.Since(slow.first) >= 70*time.Second
		})
		select {
		case err := <-pass.ends:
			t.Fatalf("the pass ended (%v) before the cut: it was not long", err)
		default:
		}
		before := np.garbage(t)
		np.cut(t, p, 200)
		err := np.recv(t, pass, "the pass")
		// The cut replaced the image: its previous chunk, segment and root
		// are garbage for the NEXT pass, not this one.
		left := np.garbage(t)
		t.Logf("the pass: %v; garbage %d before the cut, %d after the pass", err, before, left)
		if err != nil {
			t.Fatalf("the pass with a cut committed during it ended with %v", err)
		}
		if left != 3 {
			t.Fatalf("after the pass the store holds %d objects beyond the image; want the 3 the cut replaced", left)
		}
		if got := coldBlock0(t, np.ctx, np.raw, np.id); !bytes.Equal(got, bytes.Repeat([]byte{200}, 4096)) {
			t.Fatal("the image the cut committed does not read back whole: the pass deleted one of its objects")
		}
	})
}
