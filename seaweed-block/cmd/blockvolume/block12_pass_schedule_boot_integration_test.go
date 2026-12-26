//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/hostlimit"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// bootStore counts every CALL the holders make through the store client to
// the REAL store (a call of the client, as this test wraps it: one call may be
// more than one request on the wire): the calls of each second, and how many
// were in flight together.
type bootStore struct {
	*chunkstore.SWFS
	inflight, peak, total, deletes atomic.Int64
	mu                             sync.Mutex
	perSecond                      map[int64]int64
	onDelete                       atomic.Pointer[func(ctx context.Context, dir string)]
}

func (b *bootStore) enter() func() {
	n := b.inflight.Add(1)
	for {
		p := b.peak.Load()
		if n <= p || b.peak.CompareAndSwap(p, n) {
			break
		}
	}
	b.total.Add(1)
	sec := time.Now().Unix()
	b.mu.Lock()
	b.perSecond[sec]++
	b.mu.Unlock()
	return func() { b.inflight.Add(-1) }
}

func (b *bootStore) reset() {
	b.mu.Lock()
	b.perSecond = map[int64]int64{}
	b.mu.Unlock()
	b.peak.Store(0)
	b.total.Store(0)
	b.deletes.Store(0)
}

func (b *bootStore) busiestSecond() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	var m int64
	for _, n := range b.perSecond {
		if n > m {
			m = n
		}
	}
	return m
}

func (b *bootStore) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	defer b.enter()()
	return b.SWFS.LookupEntry(ctx, dir, name)
}
func (b *bootStore) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error {
	defer b.enter()()
	return b.SWFS.CreateEntry(ctx, dir, e, oExcl)
}
func (b *bootStore) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	defer b.enter()()
	return b.SWFS.UpdateEntry(ctx, dir, e, expected)
}
func (b *bootStore) UpdateEntryIfChunks(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte, fids []string) error {
	defer b.enter()()
	return b.SWFS.UpdateEntryIfChunks(ctx, dir, e, expected, fids)
}
func (b *bootStore) ListEntries(ctx context.Context, dir, prefix, startAfter string, limit uint32) ([]*filerpb.Entry, error) {
	defer b.enter()()
	return b.SWFS.ListEntries(ctx, dir, prefix, startAfter, limit)
}
func (b *bootStore) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	defer b.enter()()
	b.deletes.Add(1)
	if h := b.onDelete.Load(); h != nil {
		(*h)(ctx, dir)
	}
	if err := ctx.Err(); err != nil { // a call whose caller has given up is not sent
		return err
	}
	return b.SWFS.DeleteEntry(ctx, dir, name, expected)
}
func (b *bootStore) Put(ctx context.Context, data []byte) (string, error) {
	defer b.enter()()
	return b.SWFS.Put(ctx, data)
}
func (b *bootStore) Get(ctx context.Context, fid string) ([]byte, error) {
	defer b.enter()()
	return b.SWFS.Get(ctx, fid)
}

type bootView struct{ id string }

func (v bootView) Projection() frontend.Projection {
	return frontend.Projection{VolumeID: v.id, ReplicaID: "r1"}
}

func bootInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

// THE BOOT THAT WILL HAPPEN: MEASURE ONLY, against the REAL store.
// A hundred named volumes, each carrying what its last sessions replaced
// (about 1,600 objects of garbage: twelve cuts that each replace 133 chunks,
// their segment and their root), are all started in the same moment. Their
// first passes come across the 30 s spread, at the places their names hash
// to; the pass is under no limiter. The row prints:
//
//	the store client's calls in the busiest second, and in flight together at the peak;
//	the passes running together at the peak;
//	FROM THE PASS's ENTRY TO ITS RETURN: the longest, the 99th of a hundred, the median;
//	FROM THE START's RETURN TO THE PASS's ENTRY: the earliest and the latest;
//	a guest's first read after its start;
//	THE STOP: a polite stop's cut and the provider's close sent to one volume WHILE ITS PASS IS DELETING,
//	reported apart from the others;
//
// and THE SAME HUNDRED STARTS WITH NO GARBAGE as the base line, AFTER every
// volume has been verified clean.
//
// WHAT IS MEASURED AND WHAT IS NOT. The times are taken at
// the pass's ENTRY and RETURN and at the start's RETURN: they are NOT the
// scheduled due time, and "entry to return" is not "due to finished". The due
// time itself is the unit row's (exact, on a test clock). The counts are calls
// of the store client, not requests on the wire.
//
// ASSERTED, and only this: every pass but the stopped one RETURNS WITHOUT AN
// ERROR; the stopped one is PROVED to have been stopped while deleting (its
// 200th delete CALL is held until the stop has cancelled the pass, so the
// stop starts BEFORE the pass returns and the pass cannot finish first; the
// pass then ends by CANCELLATION, any other error failing the row; garbage of
// its volume is left); and before the base line every
// volume holds as many objects as its image (a count, not a comparison of
// names). THE TIME FROM A START's RETURN TO ITS PASS's ENTRY IS PRINTED AND NOT
// ASSERTED: it is a measurement of this run under load, not the 30 s promise.
//
// STATED LIMITS OF THE MEASURE. (1) The hundred volumes are a hundred
// attachments in ONE test process, not a hundred processes. (2) The pass is
// the pass's three steps in its order (the record read once, retention, the
// named cleaning on that reading), called here from the catalog: the composed
// pass itself is the process's and is run by the rows of the process package.
// (3) The garbage is made by real cuts with a chunk of ONE BLOCK: the count of
// objects is the intended figure, the bytes are not (1,600 chunks of 4 MiB
// a volume would be 640 GiB for the host): it measures calls, not bytes.
// (4) One store on one host, shared with whatever else the box runs.
// (5) THE STOP's TIME is a polite stop's cut and the provider's close with a
// pass running that returns AT ITS CANCELLATION (its delete call is held by
// the test): it does not include the time a store delete in flight would
// take to return.
//
// SWBLOCK_BOOT_VOLUMES and SWBLOCK_BOOT_GARBAGE scale it down for a rehearsal.
func TestBlock12PassSchedule_AHundredStartsWithGarbage(t *testing.T) {
	const spread = 30 * time.Second
	volumes := bootInt("SWBLOCK_BOOT_VOLUMES", 100)
	garbage := bootInt("SWBLOCK_BOOT_GARBAGE", 1600)
	const replaced = 133                   // chunks a cut replaces; with the segment and the root: 135 objects
	cuts := 1 + (garbage+134)/(replaced+2) // the first cut leaves nothing; each later one leaves 135
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Minute)
	defer cancel()
	cluster := startWorkspaceWeed(t)
	chunkPath := fmt.Sprintf("/boot-%d", time.Now().UnixNano())
	store := &bootStore{SWFS: cluster.client(t, chunkPath), perSecond: map[int64]int64{}}
	raw, err := chunkstore.NewBCatalog(store.SWFS, store.SWFS, chunkPath) // an observer's view, not counted
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	type vol struct {
		id        string
		ref       chunkstore.VolumeRef
		objects   string // the volume's object directory in the store
		mu        sync.Mutex
		p         *durable.DurableProvider
		returned  atomic.Int64  // unix nanoseconds: the start's return
		marks     bootPassMarks // this life's first pass: its entry, its return, its result
		firstRead time.Duration
		deleted   atomic.Int64
	}
	vols := make([]*vol, volumes)
	for i := range vols {
		id := fmt.Sprintf("boot-%03d", i)
		res, err := raw.CreateNamed(ctx, id, layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 4096})
		if err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		vols[i] = &vol{id: id, ref: res.Ref, objects: path.Join(chunkPath, layout.NamedObjectsDir, res.Ref.ID.String())}
	}
	var running, runningPeak atomic.Int64
	// start opens one volume's holder; with passes, its maintenance is on and its first pass is timed.
	start := func(v *vol, passes bool) error {
		cat, err := chunkstore.NewBCatalog(store, store, chunkPath)
		if err != nil {
			return err
		}
		cfg := durable.ProviderConfig{
			Impl: durable.ImplWALStoreChunk, StorageRoot: filepath.Join(dir, v.id), NumBlocks: 256, BlockSize: 4096, ChunkBlocks: 1, ChunkHolder: "s1/r1",
			ChunkEndpoint:      layout.Endpoint{Data: "127.0.0.1:3260", Control: "127.0.0.1:3261"},
			ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(v.ref) },
			ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
				return chunkstore.NewLayoutRemote(cat, v.ref, me)
			},
			ChunkCaptureIntervalSet: true, // no cut of the process's own
		}
		if passes {
			cfg.ChunkMaintenanceInterval, cfg.ChunkStagger = time.Hour, true
			cfg.ChunkMaintenance = func(c context.Context, _ string) (err error) {
				first := v.marks.enter()
				n := running.Add(1)
				for {
					p := runningPeak.Load()
					if n <= p || runningPeak.CompareAndSwap(p, n) {
						break
					}
				}
				defer running.Add(-1)
				defer func() {
					if first {
						v.marks.exit(err)
					}
				}()
				held, err := cat.HeldRecord(c, v.ref)
				if err != nil {
					return chunkstore.LayoutErr(err)
				}
				if _, err := cat.Retain(c, v.ref, time.Now(), false); err != nil {
					return err
				}
				res, err := cat.CleanNamedOn(c, v.ref, held)
				v.deleted.Add(int64(len(res.Deleted)))
				return chunkstore.LayoutErr(err)
			}
		}
		if err := os.MkdirAll(cfg.StorageRoot, 0o700); err != nil {
			return err
		}
		p, err := durable.NewDurableProvider(cfg, bootView{v.id})
		if err != nil {
			return err
		}
		if _, err := p.EnsureStorage(v.id); err != nil {
			return err
		}
		_, h, err := raw.OpenNamed(ctx, v.id)
		if err != nil {
			return err
		}
		if err := p.OpenAt(ctx, v.id, layout.At{VolumeID: v.ref.ID, Gen: h.Gen}); err != nil {
			return err
		}
		v.mu.Lock()
		v.p = p
		v.mu.Unlock()
		return nil
	}
	stop := func(v *vol) error {
		v.mu.Lock()
		p := v.p
		v.mu.Unlock()
		if _, _, err := p.StopCutVolume(ctx, v.id); err != nil {
			return err
		}
		return p.Close()
	}
	each := func(workers int, what string, fn func(*vol) error) {
		t.Helper()
		sem := make(chan struct{}, workers)
		errs := make(chan error, len(vols))
		var wg sync.WaitGroup
		for _, v := range vols {
			wg.Add(1)
			sem <- struct{}{}
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				if err := fn(v); err != nil {
					errs <- fmt.Errorf("%s: %w", v.id, err)
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("%s: %v", what, err)
		}
	}
	listed := func(v *vol) int {
		var walk func(d string) int
		walk = func(d string) (n int) {
			after := ""
			for {
				es, err := store.SWFS.ListEntries(ctx, d, "", after, 1000)
				if err != nil {
					t.Fatalf("list %s: %v", d, err)
				}
				for _, e := range es {
					if e.IsDirectory {
						n += walk(path.Join(d, e.Name))
					} else {
						n++
					}
					after = e.Name
				}
				if len(es) < 1000 {
					return n
				}
			}
		}
		return walk(v.objects)
	}
	const image = replaced + 2 // what a volume holds when it is clean: its chunks, their segment, the root

	// THE GARBAGE: real cuts, with maintenance off.
	made := time.Now()
	each(8, "making the garbage", func(v *vol) error {
		if err := start(v, false); err != nil {
			return err
		}
		for c := 0; c < cuts; c++ {
			block := bytes.Repeat([]byte{byte(c + 1)}, 4096)
			for b := 0; b < replaced; b++ { // one block a chunk: each write replaces one chunk at the cut
				if _, err := v.p.Backend(v.id).Write(ctx, int64(b)*4096, block); err != nil {
					return err
				}
			}
			if err := v.p.Backend(v.id).Sync(ctx); err != nil {
				return err
			}
			cut, err := v.p.AdmitManualCut(ctx, v.id, 0, fmt.Sprintf("boot-%d", c))
			if err != nil {
				return err
			}
			if _, err := cut(ctx); err != nil {
				return err
			}
		}
		return stop(v)
	})
	sample := listed(vols[0])
	t.Logf("NAMED-PASS-BOOT: %d volumes, %d cuts each of %d chunks, made in %s; volume %s holds %d objects, of which %d are its image", volumes, cuts, replaced, time.Since(made).Round(time.Second), vols[0].id, sample, image)

	// boot starts every volume at once and reports. With stopAt > 0, ONE volume (the one whose pass comes nearest
	// the middle of the spread, so that every start has returned by then) is stopped politely at the moment its
	// pass sends its stopAt-th delete: the stop overlaps a pass that is deleting.
	boot := func(label string, stopAt int64) {
		t.Helper()
		for _, v := range vols {
			v.returned.Store(0)
			v.deleted.Store(0)
			v.marks.begin() // a new life, with a channel of its own
		}
		var stopped *vol
		var stopTook time.Duration
		var stopErr error
		var stopStartedAt atomic.Int64 // unix nanoseconds: taken right before the stop is sent
		stopDone := make(chan struct{})
		if stopAt > 0 {
			stopped = vols[0]
			mid := func(v *vol) time.Duration {
				d := hostlimit.Phase(v.id+":maintenance", spread) - spread/2
				if d < 0 {
					d = -d
				}
				return d
			}
			for _, v := range vols {
				if mid(v) < mid(stopped) {
					stopped = v
				}
			}
			var seen atomic.Int64
			trigger := make(chan struct{})
			hook := func(c context.Context, d string) {
				if len(d) >= len(stopped.objects) && d[:len(stopped.objects)] == stopped.objects && seen.Add(1) == stopAt {
					// THIS IS THE PASS's OWN DELETE CALL. It is held here until the stop HAS CANCELLED THE PASS (its
					// context ends), or 60 s: so the stop starts and takes effect while the pass is inside a delete,
					// and the pass cannot finish its deletes first, however fast the store is.
					close(trigger)
					select {
					case <-c.Done():
					case <-time.After(60 * time.Second):
					}
				}
			}
			store.onDelete.Store(&hook)
			passReturned := stopped.marks.returned()
			go func() {
				defer close(stopDone)
				select {
				case <-trigger:
				case <-passReturned:
					stopErr = fmt.Errorf("the pass of %s returned before its delete number %d: nothing to stop", stopped.id, stopAt)
					return
				case <-ctx.Done():
					stopErr = ctx.Err()
					return
				}
				stopStartedAt.Store(time.Now().UnixNano())
				t0 := time.Now()
				stopErr = stop(stopped)
				stopTook = time.Since(t0)
			}()
		} else {
			store.onDelete.Store(nil)
			close(stopDone)
		}
		store.reset()
		runningPeak.Store(0)
		began := time.Now()
		each(volumes, label+": the starts", func(v *vol) error {
			if err := start(v, true); err != nil {
				return err
			}
			v.returned.Store(time.Now().UnixNano())
			t0 := time.Now()
			buf := make([]byte, 4096)
			if _, err := v.p.Backend(v.id).Read(ctx, 0, buf); err != nil {
				return err
			}
			v.firstRead = time.Since(t0)
			return nil
		})
		startsTook := time.Since(began)
		poll(t, 30*time.Minute, label+": not every first pass returned", func() bool {
			for _, v := range vols {
				if !v.marks.done() {
					return false
				}
			}
			return true
		})
		<-stopDone
		store.onDelete.Store(nil)
		var entry, took, reads []time.Duration
		var deleted int64
		for _, v := range vols {
			reads = append(reads, v.firstRead)
			deleted += v.deleted.Load()
			entered, exited, err := v.marks.result()
			if v == stopped {
				continue
			}
			// EVERY OTHER PASS RETURNS WITHOUT AN ERROR.
			if err != nil {
				t.Fatalf("%s: the first pass of %s returned %v", label, v.id, err)
			}
			entry = append(entry, entered.Sub(time.Unix(0, v.returned.Load())))
			took = append(took, exited.Sub(entered))
		}
		for _, d := range [][]time.Duration{entry, took, reads} {
			sort.Slice(d, func(a, b int) bool { return d[a] < d[b] })
		}
		last := len(took) - 1
		p99 := last - len(took)/100
		if p99 < 0 {
			p99 = 0
		}
		t.Logf("NAMED-PASS-BOOT %s: %d starts returned within %s; the store client's calls: %d in all, %d in the busiest second, %d in flight together at the peak; delete calls %d; objects the passes reported deleted %d",
			label, volumes, startsTook.Round(time.Millisecond), store.total.Load(), store.busiestSecond(), store.peak.Load(), store.deletes.Load(), deleted)
		t.Logf("NAMED-PASS-BOOT %s: passes running together at the peak: %d; FROM THE PASS's ENTRY TO ITS RETURN (%d passes that returned without an error): the longest %s, the 99th %s, the median %s",
			label, runningPeak.Load(), len(took), took[last].Round(time.Millisecond), took[p99].Round(time.Millisecond), took[len(took)/2].Round(time.Millisecond))
		t.Logf("NAMED-PASS-BOOT %s: a guest's first read after its start (%d volumes): the longest %s, the median %s",
			label, len(reads), reads[len(reads)-1].Round(time.Microsecond), reads[len(reads)/2].Round(time.Microsecond))
		t.Logf("NAMED-PASS-BOOT %s: FROM THE START's RETURN TO THE PASS's ENTRY (a measurement of this run under load; NOT the scheduled due and NOT the 30 s promise, which the unit rows check): the earliest %s, the latest %s; the spread is %s", label, entry[0].Round(time.Millisecond), entry[last].Round(time.Millisecond), spread)
		if stopped != nil {
			// THE STOPPED ONE, APART: it must have been stopped WHILE DELETING.
			_, passExited, perr := stopped.marks.result()
			left := listed(stopped) - image
			if stopErr != nil {
				t.Fatalf("%s: the polite stop of %s during its pass: %v", label, stopped.id, stopErr)
			}
			// THE PROOF OF THE OVERLAP, in three parts: the stop STARTED BEFORE the pass returned; the pass ended BY
			// CANCELLATION (any other error is a failure of the pass, not the stop's doing); garbage is left.
			if started, exited := stopStartedAt.Load(), passExited.UnixNano(); started == 0 || started > exited {
				t.Fatalf("%s: the stop of %s started at %d and its pass returned at %d: the stop did not start before the pass returned", label, stopped.id, started, exited)
			}
			if perr == nil || !(errors.Is(perr, context.Canceled) || strings.Contains(perr.Error(), "context canceled")) {
				t.Fatalf("%s: the pass of %s, stopped while deleting, returned %v; want a cancellation (an unrelated error is the pass's own failure)", label, stopped.id, perr)
			}
			if left <= 0 {
				t.Fatalf("%s: no garbage of %s is left after the stop: the pass had finished its deletes", label, stopped.id)
			}
			t.Logf("NAMED-PASS-BOOT %s: THE STOP, APART: %s was stopped politely at its pass's delete number %d; the stop started %s BEFORE its pass returned; the stop's cut and the provider's close took %s (not a process's exit); its pass returned %v; %d objects of its garbage are left for its next pass",
				label, stopped.id, stopAt, passExited.Sub(time.Unix(0, stopStartedAt.Load())).Round(time.Microsecond), stopTook.Round(time.Millisecond), perr, left)
		}
		for _, v := range vols {
			if v == stopped {
				continue
			}
			if err := stop(v); err != nil {
				t.Fatalf("%s: stop %s: %v", label, v.id, err)
			}
		}
		if stopped != nil {
			// THE STOPPED VOLUME's CLEANING IS FINISHED by its next start, before anything is compared.
			stopped.marks.begin() // A NEW LIFE: its own channel (the first life's is closed)
			if err := start(stopped, true); err != nil {
				t.Fatalf("%s: the stopped volume's next start: %v", label, err)
			}
			poll(t, 10*time.Minute, label+": the stopped volume's next pass did not return", func() bool { return stopped.marks.done() })
			if _, _, perr := stopped.marks.result(); perr != nil {
				t.Fatalf("%s: the stopped volume's next pass: %v", label, perr)
			}
			if err := stop(stopped); err != nil {
				t.Fatalf("%s: stop %s: %v", label, stopped.id, err)
			}
		}
	}
	boot("WITH THE GARBAGE", 200)
	// EVERY VOLUME HOLDS AS MANY OBJECTS AS ITS IMAGE before the base line. A COUNT, not the identity of the names: a
	// volume holding 135 objects of which one is not its image's would pass it.
	for _, v := range vols {
		if n := listed(v); n != image {
			t.Fatalf("before the base line %s holds %d objects; its image is %d: the base line would not be a boot with no garbage", v.id, n, image)
		}
	}
	t.Logf("NAMED-PASS-BOOT: all %d volumes hold %d objects each before the base line, the size of their image (a count, not a comparison of names)", volumes, image)
	boot("BASE LINE, NO GARBAGE", 0)
}
