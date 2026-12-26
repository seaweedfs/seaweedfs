package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/hostlimit"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type scheduleView struct{ id string }

func (v scheduleView) Projection() frontend.Projection {
	return frontend.Projection{VolumeID: v.id, ReplicaID: "r1"}
}

// storedObjects counts the objects the store holds under the named volumes'
// object directory (every entry that is not a directory).
func storedObjects(t *testing.T, mf *chunkstore.MemFiler, dir string) int {
	t.Helper()
	es, err := mf.ListEntries(context.Background(), dir, "", "", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range es {
		if e.GetIsDirectory() {
			n += storedObjects(t, mf, path.Join(dir, e.GetName()))
		} else {
			n++
		}
	}
	return n
}

// SHORT SESSIONS OF A NAMED VOLUME ARE CLEANED (the progress row;
// the check in one process): one named volume, started by name and
// stopped politely again and again, each session far shorter than the
// volume's phase over the maintenance interval, each replacing objects. With
// the REAL provider, the REAL pass (retention, then the named cleaning) and
// an in-memory store.
//
// JUDGED AT EVERY SESSION: (1) the first pass became DUE and ran within the
// spread of the loop's arm (the promise; here the volume's name is chosen so
// that its phase over the spread is under a second, and its phase over the
// hour-long interval is many minutes, so that the old first due never comes
// in a session); (2) it COMPLETED before the stop (an observation of this
// run: a pass that did not complete fails the row, because it would show
// nothing); (3) from the second session on, what the store holds at the
// session's end is at most what it held after the first session, plus what
// one session replaces: it does not grow with the number of sessions.
func TestBlock12NamedShortSessionsAreCleaned(t *testing.T) {
	const sessions = 6
	const spread = 30 * time.Second // the product's; this package cannot shorten it, so the NAME is chosen
	id := ""
	for i := 0; i < 100000 && id == ""; i++ {
		c := fmt.Sprintf("agent-%d", i)
		if hostlimit.Phase(c+":maintenance", spread) < 300*time.Millisecond && hostlimit.Phase(c+":maintenance", time.Hour) > 10*time.Minute {
			id = c
		}
	}
	if id == "" {
		t.Fatal("setup: no name with a phase under 300 ms over the spread and over 10 min over the hour")
	}
	t.Logf("the volume: %q; its phase over the spread %s, over the hour-long interval %s", id, hostlimit.Phase(id+":maintenance", spread), hostlimit.Phase(id+":maintenance", time.Hour))

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	mf := chunkstore.NewMemFiler()
	raw, err := chunkstore.NewBCatalog(mf, mf.Blobs(), "/sched") // an observer's view: no binding
	if err != nil {
		t.Fatal(err)
	}
	res, err := raw.CreateNamed(ctx, id, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	objects := "/sched/" + layout.NamedObjectsDir
	var afterFirst int
	for s := 1; s <= sessions; s++ {
		cat, err := chunkstore.NewBCatalog(mf, mf.Blobs(), "/sched") // this session's process
		if err != nil {
			t.Fatal(err)
		}
		real := newChunkMaintenance(cat, res.Ref, func(context.Context) (layoutCleaner, error) { return nil, errors.New("not a named volume") }, true, time.Now)
		passed := make(chan error, 16)
		cfg := durable.ProviderConfig{
			Impl: durable.ImplWALStoreChunk, StorageRoot: root, NumBlocks: 64, BlockSize: 4096, ChunkBlocks: 4, ChunkHolder: "s1/r1",
			ChunkEndpoint:      layout.Endpoint{Data: "127.0.0.1:3260", Control: "127.0.0.1:3261"},
			ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(res.Ref) },
			ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
				return chunkstore.NewLayoutRemote(cat, res.Ref, me)
			},
			ChunkMaintenanceInterval: time.Hour, ChunkStagger: true,
			ChunkCaptureIntervalSet: true, // background capture OFF, said explicitly: a named volume's default is a cut timer of its own
			ChunkMaintenance: func(c context.Context, vol string) error {
				err := real(c, vol)
				select {
				case passed <- err:
				default:
				}
				return err
			},
		}
		p, err := durable.NewDurableProvider(cfg, scheduleView{id})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.EnsureStorage(id); err != nil {
			t.Fatal(err)
		}
		_, h, err := raw.OpenNamed(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		armed := time.Now()
		if err := p.OpenAt(ctx, id, layout.At{VolumeID: res.Ref.ID, Gen: h.Gen}); err != nil {
			t.Fatalf("session %d: the start by name: %v", s, err)
		}
		// (1) and (2): the first pass is due within the spread and completes.
		select {
		case err := <-passed:
			if err != nil {
				t.Fatalf("session %d: the first pass: %v", s, err)
			}
			t.Logf("session %d: the first pass completed %s after the start returned", s, time.Since(armed).Round(time.Millisecond))
		case <-time.After(10 * time.Second):
			t.Fatalf("session %d: no pass completed within 10 s of the start (this volume's first due is %s after the loop's arm)", s, hostlimit.Phase(id+":maintenance", spread))
		}
		// The session's work: the same chunk written again, so that its cut replaces objects.
		if _, err := p.Backend(id).Write(ctx, 0, bytes.Repeat([]byte{byte(s)}, 4096)); err != nil {
			t.Fatal(err)
		}
		if err := p.Backend(id).Sync(ctx); err != nil {
			t.Fatal(err)
		}
		if verdict, _, err := p.StopCutVolume(ctx, id); err != nil {
			t.Fatalf("session %d: the polite stop's cut: %v (%v)", s, err, verdict)
		}
		if err := p.Close(); err != nil {
			t.Fatalf("session %d: close: %v", s, err)
		}
		n := storedObjects(t, mf, objects)
		t.Logf("session %d: the store holds %d objects at its end", s, n)
		if s == 1 {
			afterFirst = n
			continue
		}
		// (3): what one session replaces is one chunk, the segment and the root that named it.
		if n > afterFirst+3 {
			t.Fatalf("session %d: the store holds %d objects at its end; after the first session it held %d: the sessions' garbage is not cleaned (it grows with every session)", s, n, afterFirst)
		}
	}
}

// storedNames lists the objects the store holds under dir, by path.
func storedNames(t *testing.T, mf *chunkstore.MemFiler, dir string, into map[string]bool) map[string]bool {
	t.Helper()
	if into == nil {
		into = map[string]bool{}
	}
	es, err := mf.ListEntries(context.Background(), dir, "", "", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range es {
		if e.GetIsDirectory() {
			storedNames(t, mf, path.Join(dir, e.GetName()), into)
		} else {
			into[path.Join(dir, e.GetName())] = true
		}
	}
	return into
}

// coldImage reads the WHOLE image the record names from the store alone
// (another process's view: no binding, no local copy): every chunk, and
// zeros where the image names none. blocks is the volume's size in blocks of
// 4096, chunkBlocks its chunk's.
func coldImage(t *testing.T, ctx context.Context, raw *chunkstore.BCatalog, id string, blocks, chunkBlocks int) []byte {
	t.Helper()
	ref, h, err := raw.OpenNamed(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]byte, blocks*4096)
	if h.Current == nil || *h.Current == layout.EmptyRoot {
		return out
	}
	st, err := raw.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := layout.NewNamedReader("/sched/"+layout.NamedObjectsDir, ref.ID, st.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	img, err := reader.Open(ctx, *h.Current)
	if err != nil {
		t.Fatalf("a cold open of the record's current image: %v", err)
	}
	for c := 0; c < blocks/chunkBlocks; c++ {
		chunkRef, zero, err := img.Resolve(ctx, uint64(c))
		if err != nil {
			t.Fatalf("chunk %d: %v", c, err)
		}
		if zero {
			continue
		}
		chunk, err := reader.ReadRef(ctx, chunkRef)
		if err != nil {
			t.Fatalf("a cold read of chunk %d: %v", c, err)
		}
		copy(out[c*chunkBlocks*4096:], chunk)
	}
	return out
}

// imageWith is the whole image expected: block 0 holds b, everything else is zero.
func imageWith(b []byte, blocks int) []byte {
	out := make([]byte, blocks*4096)
	copy(out, b)
	return out
}

// coldBlock0 is block 0 of the whole cold image.
func coldBlock0(t *testing.T, ctx context.Context, raw *chunkstore.BCatalog, id string) []byte {
	t.Helper()
	return coldImage(t, ctx, raw, id, 64, 4)[:4096]
}

// AFTER A KILL, A NAMED VOLUME's FIRST PASS RUNS BEFORE ITS FIRST CUT AND TAKES
// NOTHING THE CUT NEEDS (the condition for
// dropping the killed-start wait). The holder dies with unpublished changes
// in its local copy and a session open on the record that has uploaded and
// not committed. At the next start the pass is due within the spread and
// runs with no cut attempt made; THE ORDER IS FORCED: this process makes no
// cut of its own (background capture is switched off explicitly; a named
// volume's default would cut by a timer), and the test asks for the
// first cut only after the pass has returned.
//
// ASSERTED: (i) the pass deleted EXACTLY ONE object, the killed session's
// upload, by name (THIS FIXTURE IS SETTLED: the upload landed before the
// kill; an upload that lands after a pass has listed waits for another
// pass); (ii) nothing it deleted is needed: THE WHOLE IMAGE the record named
// when the pass ran reads back from a cold reader, every block, the zeros
// included, and so does the whole image the first cut then commits, with
// the block that was unpublished at the kill.
func TestBlock12NamedPassAfterAKillRunsBeforeTheFirstCut(t *testing.T) {
	const spread = 30 * time.Second
	id := ""
	for i := 0; i < 100000 && id == ""; i++ {
		c := fmt.Sprintf("agent-%d", i)
		if hostlimit.Phase(c+":maintenance", spread) < 300*time.Millisecond && hostlimit.Phase(c+":maintenance", time.Hour) > 10*time.Minute {
			id = c
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	mf := chunkstore.NewMemFiler()
	raw, err := chunkstore.NewBCatalog(mf, mf.Blobs(), "/sched")
	if err != nil {
		t.Fatal(err)
	}
	res, err := raw.CreateNamed(ctx, id, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	objects := "/sched/" + layout.NamedObjectsDir
	start := func(passed chan error) (*durable.DurableProvider, *chunkstore.BCatalog) {
		cat, err := chunkstore.NewBCatalog(mf, mf.Blobs(), "/sched")
		if err != nil {
			t.Fatal(err)
		}
		real := newChunkMaintenance(cat, res.Ref, func(context.Context) (layoutCleaner, error) { return nil, errors.New("not a named volume") }, true, time.Now)
		cfg := durable.ProviderConfig{
			Impl: durable.ImplWALStoreChunk, StorageRoot: root, NumBlocks: 64, BlockSize: 4096, ChunkBlocks: 4, ChunkHolder: "s1/r1",
			ChunkEndpoint:      layout.Endpoint{Data: "127.0.0.1:3260", Control: "127.0.0.1:3261"},
			ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(res.Ref) },
			ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
				return chunkstore.NewLayoutRemote(cat, res.Ref, me)
			},
			ChunkMaintenanceInterval: time.Hour, ChunkStagger: true,
			ChunkCaptureIntervalSet: true, // background capture OFF, said explicitly: a named volume's default is a cut timer of its own
			ChunkMaintenance: func(c context.Context, vol string) error {
				err := real(c, vol)
				select {
				case passed <- err:
				default:
				}
				return err
			},
		}
		p, err := durable.NewDurableProvider(cfg, scheduleView{id})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.EnsureStorage(id); err != nil {
			t.Fatal(err)
		}
		_, h, err := raw.OpenNamed(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.OpenAt(ctx, id, layout.At{VolumeID: res.Ref.ID, Gen: h.Gen}); err != nil {
			t.Fatalf("the start by name: %v", err)
		}
		return p, cat
	}
	wait := func(passed chan error, what string) {
		t.Helper()
		select {
		case err := <-passed:
			if err != nil {
				t.Fatalf("%s: %v", what, err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: no pass completed within 10 s of the start", what)
		}
	}

	// THE FIRST LIFE: one block published by a cut, then one written and acknowledged but NOT published, then a
	// session of this holder that uploads and does not commit; then the process is gone (no stop cut).
	passed1 := make(chan error, 16)
	p1, cat1 := start(passed1)
	wait(passed1, "the first life's first pass")
	published, unpublished := bytes.Repeat([]byte{0xa1}, 4096), bytes.Repeat([]byte{0xb2}, 4096)
	if _, err := p1.Backend(id).Write(ctx, 0, published); err != nil {
		t.Fatal(err)
	}
	if err := p1.Backend(id).Sync(ctx); err != nil {
		t.Fatal(err)
	}
	cut, err := p1.AdmitManualCut(ctx, id, 0, "t3")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cut(ctx); err != nil {
		t.Fatalf("the first life's cut: %v", err)
	}
	if got := coldBlock0(t, ctx, raw, id); !bytes.Equal(got, published) {
		t.Fatal("setup: the published block does not read back cold")
	}
	if _, err := p1.Backend(id).Write(ctx, 0, unpublished); err != nil {
		t.Fatal(err)
	}
	if err := p1.Backend(id).Sync(ctx); err != nil {
		t.Fatal(err)
	}
	_, held, err := raw.OpenNamed(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	dying, err := chunkstore.NewLayoutRemote(cat1, res.Ref, layout.HolderID{Epoch: held.Epoch, Holder: held.Holder, ClaimID: held.ClaimID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dying.Begin(ctx); err != nil {
		t.Fatalf("the dying session's begin: %v", err)
	}
	orphan := bytes.Repeat([]byte{0xc3}, 4*4096)
	key := dying.ChunkKey(7, layout.Sum(orphan))
	if err := dying.Put(ctx, key, orphan); err != nil {
		t.Fatalf("the dying session's upload: %v", err)
	}
	parsed, err := chunkstore.ParseLayoutKey(key)
	if err != nil {
		t.Fatal(err)
	}
	uploaded := ""
	for name := range storedNames(t, mf, objects, nil) {
		if path.Base(name) == path.Base(parsed.Chunk.Path()) {
			uploaded = name
		}
	}
	if uploaded == "" {
		t.Fatalf("setup: the dying session's upload %s is not in the store", parsed.Chunk.Path())
	}
	_, atKill, err := raw.OpenNamed(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("at the kill: the record at generation %d, activity %+v; the upload %s", atKill.Gen, atKill.Activity, path.Base(uploaded))
	if err := p1.Close(); err != nil { // the process ends with no stop cut: its local copy keeps the unpublished block
		t.Logf("the first life's end: %v", err)
	}

	// THE NEXT START: the pass first, with no cut attempt made.
	before := storedNames(t, mf, objects, nil)
	passed2 := make(chan error, 16)
	p2, _ := start(passed2)
	defer p2.Close()
	wait(passed2, "the first pass after the kill (no cut attempt has been made)")
	_, atPass, err := raw.OpenNamed(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	after := storedNames(t, mf, objects, nil)
	var gone []string
	for name := range before {
		if !after[name] {
			gone = append(gone, name)
			t.Logf("the pass deleted %s", path.Base(name))
		}
	}
	deleted := len(gone)
	t.Logf("ORDER: the start's record at generation %d; the pass returned (%d deletes); the first cut is asked for now", atPass.Gen, deleted)
	if len(gone) != 1 || gone[0] != uploaded {
		t.Fatalf("(i) the pass deleted %v; want exactly the killed session's upload %s", gone, path.Base(uploaded))
	}
	if got := coldImage(t, ctx, raw, id, 64, 4); !bytes.Equal(got, imageWith(published, 64)) {
		t.Fatal("(ii) after the pass, the WHOLE image the record names does not read back from a cold reader (every block, zeros included)")
	}
	// The first cut, only now.
	cut2, err := p2.AdmitManualCut(ctx, id, 0, "t3-first")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cut2(ctx); err != nil {
		t.Fatalf("the first cut after the kill: %v", err)
	}
	if got := coldImage(t, ctx, raw, id, 64, 4); !bytes.Equal(got, imageWith(unpublished, 64)) {
		t.Fatal("(ii) after the first cut, the WHOLE image does not read back from a cold reader with the block that was unpublished at the kill")
	}
}

// heldDeletes is the in-memory store with its object deletes gated: after
// pass deletes have gone through, the next one waits until its caller gives
// up (its context ends), and then fails with that.
type heldDeletes struct {
	*chunkstore.MemFiler
	objects string
	pass    int
	mu      sync.Mutex
	done    int
	held    chan struct{}
}

func (f *heldDeletes) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	if strings.HasPrefix(dir, f.objects) {
		f.mu.Lock()
		hold := f.done >= f.pass
		if !hold {
			f.done++
		} else if f.held != nil {
			close(f.held)
			f.held = nil
		}
		f.mu.Unlock()
		if hold {
			<-ctx.Done()
			return ctx.Err()
		}
	}
	return f.MemFiler.DeleteEntry(ctx, dir, name, expected)
}

// A POLITE STOP DURING A RUNNING FIRST PASS: the pass is cancelled
// and JOINED before the stop ends, the deletes it made stay made (a delete is
// final and may be repeated), the stop's final cut and the provider's close
// stay inside the stop's bound, and the next start's pass finishes the
// cleaning. WHAT IS TIMED is the stop's cut and the provider's close in this
// process, NOT a process's exit: that is the process row's.
func TestBlock12NamedStopDuringTheFirstPass(t *testing.T) {
	const spread = 30 * time.Second
	id := ""
	for i := 0; i < 100000 && id == ""; i++ {
		c := fmt.Sprintf("agent-%d", i)
		if hostlimit.Phase(c+":maintenance", spread) < 300*time.Millisecond && hostlimit.Phase(c+":maintenance", time.Hour) > 10*time.Minute {
			id = c
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	mf := chunkstore.NewMemFiler()
	objects := "/sched/" + layout.NamedObjectsDir
	raw, err := chunkstore.NewBCatalog(mf, mf.Blobs(), "/sched")
	if err != nil {
		t.Fatal(err)
	}
	res, err := raw.CreateNamed(ctx, id, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	start := func(f chunkstore.Filer, passed chan error) *durable.DurableProvider {
		cat, err := chunkstore.NewBCatalog(f, mf.Blobs(), "/sched")
		if err != nil {
			t.Fatal(err)
		}
		real := newChunkMaintenance(cat, res.Ref, func(context.Context) (layoutCleaner, error) { return nil, errors.New("not a named volume") }, true, time.Now)
		cfg := durable.ProviderConfig{
			Impl: durable.ImplWALStoreChunk, StorageRoot: root, NumBlocks: 64, BlockSize: 4096, ChunkBlocks: 4, ChunkHolder: "s1/r1",
			ChunkEndpoint:      layout.Endpoint{Data: "127.0.0.1:3260", Control: "127.0.0.1:3261"},
			ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(res.Ref) },
			ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
				return chunkstore.NewLayoutRemote(cat, res.Ref, me)
			},
			ChunkMaintenanceInterval: time.Hour, ChunkStagger: true,
			ChunkCaptureIntervalSet: true, // background capture OFF, said explicitly: a named volume's default is a cut timer of its own
			ChunkMaintenance: func(c context.Context, vol string) error {
				err := real(c, vol)
				select {
				case passed <- err:
				default:
				}
				return err
			},
		}
		p, err := durable.NewDurableProvider(cfg, scheduleView{id})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.EnsureStorage(id); err != nil {
			t.Fatal(err)
		}
		_, h, err := raw.OpenNamed(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.OpenAt(ctx, id, layout.At{VolumeID: res.Ref.ID, Gen: h.Gen}); err != nil {
			t.Fatalf("the start by name: %v", err)
		}
		return p
	}
	recv := func(ch <-chan error, what string) error {
		t.Helper()
		select {
		case err := <-ch:
			return err
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: not within 10 s", what)
			return nil
		}
	}
	stop := func(p *durable.DurableProvider) time.Duration {
		t.Helper()
		t0 := time.Now()
		if verdict, _, err := p.StopCutVolume(ctx, id); err != nil {
			t.Fatalf("the polite stop's cut: %v (%v)", err, verdict)
		}
		if err := p.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		return time.Since(t0)
	}

	// THE FIRST LIFE leaves garbage: the same chunk published three times.
	passed1 := make(chan error, 16)
	p1 := start(mf, passed1)
	if err := recv(passed1, "the first life's first pass"); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := p1.Backend(id).Write(ctx, 0, bytes.Repeat([]byte{byte(i)}, 4096)); err != nil {
			t.Fatal(err)
		}
		if err := p1.Backend(id).Sync(ctx); err != nil {
			t.Fatal(err)
		}
		cut, err := p1.AdmitManualCut(ctx, id, 0, fmt.Sprintf("t4-%d", i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cut(ctx); err != nil {
			t.Fatalf("cut %d: %v", i, err)
		}
	}
	stop(p1)
	garbage := storedObjects(t, mf, objects) - 3 // the image is a chunk, a segment and a root
	if garbage < 4 {
		t.Fatalf("setup: the first life left %d objects of garbage; the row needs several", garbage)
	}

	// THE SECOND LIFE: its first pass makes two deletes and is held at the third; the stop arrives.
	gate := &heldDeletes{MemFiler: mf, objects: objects, pass: 2, held: make(chan struct{})}
	held := gate.held
	passed2 := make(chan error, 16)
	p2 := start(gate, passed2)
	select {
	case <-held:
	case <-time.After(10 * time.Second):
		t.Fatal("the second life's first pass did not reach its third delete within 10 s")
	}
	took := stop(p2)
	var passErr error
	select {
	case passErr = <-passed2:
	default:
		t.Fatal("the stop ended while the pass was still running: it was not joined")
	}
	if passErr == nil {
		t.Fatal("the pass held at a delete returned success when the stop cancelled it")
	}
	left := storedObjects(t, mf, objects) - 3
	t.Logf("the stop during the pass: %s for the final cut and the provider's close (not a process exit); the pass ended with %v; garbage before %d, after %d", took.Round(time.Millisecond), passErr, garbage, left)
	if took > namedStopLimit {
		t.Fatalf("the stop took %s with a pass running; its bound is %s", took, namedStopLimit)
	}
	if left != garbage-2 {
		t.Fatalf("after the cancelled pass the store holds %d objects of garbage; want %d (the two deletes it made stay made, the rest is left)", left, garbage-2)
	}

	// THE THIRD LIFE: its pass finishes the cleaning.
	passed3 := make(chan error, 16)
	p3 := start(mf, passed3)
	defer p3.Close()
	if err := recv(passed3, "the third life's first pass"); err != nil {
		t.Fatalf("the next start's pass: %v", err)
	}
	if n := storedObjects(t, mf, objects) - 3; n != 0 {
		t.Fatalf("after the next start's pass the store still holds %d objects of garbage", n)
	}
	if got := coldBlock0(t, ctx, raw, id); !bytes.Equal(got, bytes.Repeat([]byte{3}, 4096)) {
		t.Fatal("the image does not read back whole from a cold reader after the three lives")
	}
}

// scheduledPairForThePass is a named volume held by this process with two scheduled snapshots, keep 1, each cut
// replacing the same chunk (so the older snapshot names objects nothing else names), and the REAL maintenance pass
// over it. wrap, when set, stands between the catalog and the in-memory store.
func scheduledPairForThePass(t *testing.T, wrap func(*chunkstore.MemFiler) chunkstore.Filer) (context.Context, *chunkstore.MemFiler, chunkstore.VolumeRef, *chunkstore.LayoutStore, func(context.Context, string) error) {
	t.Helper()
	ctx := context.Background()
	mf := chunkstore.NewMemFiler()
	var f chunkstore.Filer = mf
	if wrap != nil {
		f = wrap(mf)
	}
	cat, err := chunkstore.NewBCatalog(f, mf.Blobs(), "/sched")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 8 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	ref := res.Ref
	st, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	born, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	g, _ := born.Birth()
	live, err := layout.StartAt(ctx, st, "s1/r1", layout.Endpoint{}, layout.LocalRoot{Geometry: g, ClaimID: "k", Fresh: true, Position: born.Position}, layout.At{VolumeID: ref.ID, Gen: born.Gen})
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	t.Cleanup(cat.BindVolume(ref, live))
	r, err := chunkstore.NewLayoutRemote(cat, ref, layout.HolderID{Epoch: live.Epoch, Holder: live.Holder, ClaimID: live.ClaimID})
	if err != nil {
		t.Fatal(err)
	}
	// Two scheduled snapshots, keep 1: each cut replaces the same chunk, so the older one names objects nothing else names.
	for i, name := range []string{"s-old", "s-new"} {
		if _, err := r.Begin(ctx); err != nil {
			t.Fatal(err)
		}
		b := bytes.Repeat([]byte{byte('a' + i)}, 8*4096)
		key := r.ChunkKey(1, layout.Sum(b))
		if err := r.Put(ctx, key, b); err != nil {
			t.Fatal(err)
		}
		c := storage.ChunkRef{Key: key, SHA256: layout.Sum(b), Encoding: "full"}
		r.SetSnapshot(name, layout.SnapshotMeta{CreatedNs: int64(i + 1), Class: layout.ClassScheduled, Labels: map[string]string{retain.LabelScheduleKeep: "1"}}, 0)
		h, err := r.GetHead(ctx)
		if err != nil {
			t.Fatal(err)
		}
		exp := storage.ChunkHeadVersion{Gen: h.Gen, Epoch: live.Epoch}
		next := storage.ChunkHead{Epoch: live.Epoch, RemoteLSN: uint64(i + 1)}
		changes := map[uint64]*storage.ChunkRef{1: &c}
		if err := r.CheckCommitDelta(ctx, exp, next, changes); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if _, err := r.CASHeadDelta(ctx, exp, next, changes); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	pass := newChunkMaintenance(cat, ref, func(context.Context) (layoutCleaner, error) { return nil, errors.New("not a named volume") }, true, func() time.Time { return time.Unix(0, 10) })
	return ctx, mf, ref, st, pass
}

// WHAT RETENTION FREES WAITS FOR THE NEXT PASS (a stated fact of the
// pass, not a promise): the pass reads the record ONCE, at its top; then
// retention; then the cleaning on that first reading. A snapshot retention
// retires in THIS pass is still named in the cleaning's view, so what only it
// named stays in the store though the pass succeeded. The next pass (an
// interval later, or the next start's) takes it. With the REAL pass.
func TestBlock12MaintenanceWhatRetentionFreesWaitsForTheNextPass(t *testing.T) {
	ctx, mf, _, st, pass := scheduledPairForThePass(t, nil)
	names := func() map[string]bool {
		h, _, err := st.ReadHead(ctx)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]bool{}
		for n := range h.Snapshots {
			out[n] = true
		}
		return out
	}
	objects := "/sched/" + layout.NamedObjectsDir
	if got := names(); !got["s-old"] || !got["s-new"] {
		t.Fatalf("setup: snapshots %v", got)
	}
	n0 := storedObjects(t, mf, objects)
	if err := pass(ctx, "v1"); err != nil {
		t.Fatalf("the first pass: %v", err)
	}
	n1 := storedObjects(t, mf, objects)
	if got := names(); got["s-old"] || !got["s-new"] {
		t.Fatalf("after the first pass the snapshots are %v; want s-old retired by retention, s-new kept", got)
	}
	if n1 != n0 {
		t.Fatalf("the pass that retired the snapshot also deleted %d objects; the stated fact is that it deletes none of what the retire freed (its view was read before the retire)", n0-n1)
	}
	if err := pass(ctx, "v1"); err != nil {
		t.Fatalf("the second pass: %v", err)
	}
	n2 := storedObjects(t, mf, objects)
	t.Logf("objects in the store: %d before, %d after the pass that retired s-old, %d after the next pass", n0, n1, n2)
	if n2 != n1-3 {
		t.Fatalf("after the next pass the store holds %d objects; want %d (the retired snapshot's own chunk, segment and root are taken)", n2, n1-3)
	}
}

// countedStoreCalls counts what a pass asks of the store.
type countedStoreCalls struct {
	*chunkstore.MemFiler
	lookups, lists, deletes, updates, creates atomic.Int64
}

func (c *countedStoreCalls) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	c.lookups.Add(1)
	return c.MemFiler.LookupEntry(ctx, dir, name)
}
func (c *countedStoreCalls) ListEntries(ctx context.Context, dir, prefix, startAfter string, limit uint32) ([]*filerpb.Entry, error) {
	c.lists.Add(1)
	return c.MemFiler.ListEntries(ctx, dir, prefix, startAfter, limit)
}
func (c *countedStoreCalls) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	c.deletes.Add(1)
	return c.MemFiler.DeleteEntry(ctx, dir, name, expected)
}
func (c *countedStoreCalls) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	c.updates.Add(1)
	return c.MemFiler.UpdateEntry(ctx, dir, e, expected)
}
func (c *countedStoreCalls) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error {
	c.creates.Add(1)
	return c.MemFiler.CreateEntry(ctx, dir, e, oExcl)
}
func (c *countedStoreCalls) take() [5]int64 {
	return [5]int64{c.lookups.Swap(0), c.lists.Swap(0), c.deletes.Swap(0), c.updates.Swap(0), c.creates.Swap(0)}
}

// WHAT ONE PASS ASKS OF THE STORE (MEASURE, with three facts
// asserted): the entry lookups, listing calls, deletes and writes of the real
// pass on an in-memory store, for a pass that retires a snapshot, a pass that
// takes three objects of garbage, and a pass on a volume with nothing to do.
// A pass now runs at every start of a named volume: this is its price there.
// Asserted: an idle pass writes nothing and deletes nothing; a pass deletes
// exactly its garbage, one request an object.
//
// THE LISTING COUNT IS THIS FIXTURE's: five calls for a
// volume this small; the listing goes by buckets and by pages of 1000
// entries, so it grows with the objects a volume holds. It is printed, not
// asserted.
//
// LIMIT OF THE COUNT: these are the store's ENTRY calls. The bytes of a root
// or a segment are read from the blob store and are not in it; nor is time:
// the store is in memory. A hundred starts against the real store are
// measured on Linux.
func TestBlock12MaintenanceStoreRequestsOfOnePass(t *testing.T) {
	var counted *countedStoreCalls
	ctx, _, _, _, pass := scheduledPairForThePass(t, func(mf *chunkstore.MemFiler) chunkstore.Filer {
		counted = &countedStoreCalls{MemFiler: mf}
		return counted
	})
	counted.take()
	run := func(what string) [5]int64 {
		t.Helper()
		if err := pass(ctx, "v1"); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		n := counted.take()
		t.Logf("PASS-STORE-REQUESTS %s: lookups=%d lists=%d deletes=%d record_or_entry_updates=%d creates=%d", what, n[0], n[1], n[2], n[3], n[4])
		return n
	}
	retiring := run("a pass that retires one snapshot (nothing to delete yet)")
	garbage := run("a pass with three objects of garbage")
	idle := run("an idle pass")
	if retiring[2] != 0 || retiring[3] != 1 {
		t.Fatalf("the retiring pass: %d deletes, %d updates; want no delete and the one record write of the retire", retiring[2], retiring[3])
	}
	if garbage[2] != 3 || garbage[3] != 0 || garbage[4] != 0 {
		t.Fatalf("the pass with garbage: %d deletes, %d updates, %d creates; want 3 deletes (one request an object) and no write", garbage[2], garbage[3], garbage[4])
	}
	if idle[2] != 0 || idle[3] != 0 || idle[4] != 0 {
		t.Fatalf("the idle pass: %d deletes, %d updates, %d creates; want none", idle[2], idle[3], idle[4])
	}
}
