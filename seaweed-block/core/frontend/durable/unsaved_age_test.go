package durable

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// The age of what is not saved is the time since the last moment at which
// nothing was unsaved. The limit L is what its owner bears: with a timer of T,
// L is T and the smaller of T and 10 minutes. All on simulated time, with the
// real store, layer and loop.

// ageBlobs is a store that can be away, or slow.
type ageBlobs struct {
	*kzLayoutBlobs
	away  atomic.Bool
	fails atomic.Int64 // so many uploads fail
	takes atomic.Int64 // each upload of a chunk, in ns
	// after runs once, after the next upload.
	after atomic.Pointer[func()]
}

func (b *ageBlobs) Put(ctx context.Context, data []byte) (string, error) {
	if b.away.Load() || b.fails.Add(-1) >= 0 {
		return "", errors.New("test: the store is away")
	}
	var takes time.Duration
	if len(data) >= 16*4096 { // not the record's own small objects
		takes = time.Duration(b.takes.Load())
	}
	select {
	case <-time.After(takes):
	case <-ctx.Done():
		return "", ctx.Err()
	}
	id, err := b.kzLayoutBlobs.Put(ctx, data)
	if f := b.after.Swap(nil); f != nil {
		(*f)()
	}
	return id, err
}

// ageFiler loses the answer of one record write that lands, and from then on
// no read of the record is answered.
type ageFiler struct{ *openAtFiler }

func (f *ageFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	was := f.armed.Load()
	err := f.openAtFiler.UpdateEntry(ctx, dir, e, expected)
	if was && !f.armed.Load() {
		f.readsFailing.Store(true)
	}
	return err
}

type aged struct {
	*DurableProvider
	ctx context.Context
	f   *ageFiler
	b   *ageBlobs
	cat *chunkstore.BCatalog
	ref chunkstore.VolumeRef
}

// provider is a server with its disk at root.
func (a *aged) provider(t *testing.T, root, holder string, T time.Duration) *DurableProvider {
	t.Helper()
	p, err := NewDurableProvider(ProviderConfig{
		Impl: ImplWALStoreChunk, StorageRoot: root, BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16, ChunkHolder: holder,
		ChunkEndpoint:      layout.Endpoint{Data: "127.0.0.1:3260", Control: "127.0.0.1:3261"},
		ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return a.cat.Store(a.ref) },
		ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
			return chunkstore.NewLayoutRemote(a.cat, a.ref, me)
		},
		ChunkCaptureInterval: T, ChunkCaptureIntervalSet: true,
		ChunkUploadConcurrency: 1,
	}, noMaster)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// newAged is a new volume that serves and has had no write.
func newAged(t *testing.T, root string, T time.Duration) *aged {
	t.Helper()
	a := &aged{ctx: context.Background(), f: &ageFiler{&openAtFiler{MemFiler: chunkstore.NewMemFiler()}}, b: &ageBlobs{kzLayoutBlobs: &kzLayoutBlobs{b: map[string][]byte{}}}}
	var err error
	if a.cat, err = chunkstore.NewBCatalog(a.f, a.b, "/open-at"); err != nil {
		t.Fatal(err)
	}
	res, err := a.cat.CreateNamed(a.ctx, "v1", quietGeometry())
	if err != nil || res.Outcome != chunkstore.NamedCreated {
		t.Fatalf("create: %+v %v", res, err)
	}
	a.ref = res.Ref
	a.DurableProvider = a.provider(t, root, "srv-a", T)
	quietOpen(t, a.ctx, a.DurableProvider, a.ref, res.Gen)
	return a
}

func (a *aged) write(t *testing.T, fill byte) {
	t.Helper()
	quietWrite(t, a.ctx, a.DurableProvider, 0, fill)
}

func (a *aged) command(t *testing.T) {
	t.Helper()
	if _, err := a.CutVolume(a.ctx, "v1", 0); err != nil {
		t.Fatalf("the save on command: %v", err)
	}
}

type unsavedAge struct {
	State        string `json:"state"`
	Seconds      int64  `json:"seconds"`
	LimitSeconds int64  `json:"limitSeconds"`
	Alarm        bool   `json:"alarm"`
	Reason       string `json:"reason"`
	Copy         string `json:"copy"`
}

func (a *aged) age(t *testing.T) unsavedAge {
	t.Helper()
	for _, st := range a.DurableStatuses() {
		if st.VolumeID != "v1" || st.Chunk == nil {
			continue
		}
		b, err := json.Marshal(st.Chunk)
		if err != nil {
			t.Fatal(err)
		}
		var s struct {
			Unsaved *unsavedAge `json:"unsaved"`
		}
		if err := json.Unmarshal(b, &s); err != nil {
			t.Fatal(err)
		}
		if s.Unsaved == nil {
			t.Fatalf("the status does not say how old the unsaved writes are; it has unprotectedSince = %v ago", sinceOf(st.Chunk))
		}
		if id, _, _ := a.volumes["v1"].storage.(*storage.WALStore).LayoutIdentity(); s.Unsaved.Copy != id || id == "" {
			t.Errorf("the age is of the local copy %q; want %q", s.Unsaved.Copy, id)
		}
		return *s.Unsaved
	}
	t.Fatal("no status of the volume")
	return unsavedAge{}
}

func sinceOf(c *ChunkStatus) any {
	if c.Stats.UnprotectedSinceNs == 0 {
		return "unknown"
	}
	return time.Since(time.Unix(0, c.Stats.UnprotectedSinceNs))
}

// requireAge: the state, and an age of want and at most 2 s more.
func (a *aged) requireAge(t *testing.T, when, state string, want time.Duration) unsavedAge {
	t.Helper()
	g := a.age(t)
	if alarm := g.State == "over" || g.State == "not_known" && g.LimitSeconds > 0 && g.Seconds > g.LimitSeconds; g.Alarm != alarm {
		t.Errorf("%s: %+v; want alarm = %t", when, g, alarm)
	}
	if d := time.Duration(g.Seconds)*time.Second - want; g.State != state || d < 0 || d > 2*time.Second {
		t.Errorf("%s: %s, %d s; want %s, %.0f s", when, g.State, g.Seconds, state, want.Seconds())
	}
	return g
}

func ageTest(t *testing.T, f func(t *testing.T)) { t.Helper(); synctest.Test(t, f) }

// An idle volume is not getting older.
func TestUnsavedAgeStartsAtTheLastLook(t *testing.T) {
	ageTest(t, func(t *testing.T) {
		a := newAged(t, t.TempDir(), 5*time.Minute)
		a.write(t, 1)
		a.command(t)
		bubbleTimePasses(t, "an hour idle", time.Hour)
		a.requireAge(t, "idle for an hour", "saved", 0)
		a.b.away.Store(true) // the timer is due: its save must not land
		a.write(t, 2)
		bubbleTimePasses(t, "a minute", time.Minute)
		a.requireAge(t, "a minute after the write", "within", time.Minute)
	})
}

// A volume without a write since its opening gets no timer save at all, but the
// loop looks at it. The status is not read before the write: that is a look too.
func TestUnsavedAgeOfAVolumeThatWasNeverWritten(t *testing.T) {
	ageTest(t, func(t *testing.T) {
		a := newAged(t, t.TempDir(), 5*time.Minute)
		bubbleTimePasses(t, "an hour", time.Hour)
		a.b.away.Store(true) // the timer is due: its save must not land
		a.write(t, 1)
		bubbleTimePasses(t, "a minute", time.Minute)
		a.requireAge(t, "a minute after the first write", "within", time.Minute)
	})
}

// A restored volume that nobody uses makes no save, and has nothing to save.
func TestUnsavedAgeOfARestoredIdleVolume(t *testing.T) {
	ageTest(t, func(t *testing.T) {
		a := newAged(t, t.TempDir(), 5*time.Minute)
		a.write(t, 1)
		a.command(t)
		_ = a.Close()
		h := quietRecord(t, a.ctx, a.cat, a.ref)
		a.DurableProvider = a.provider(t, t.TempDir(), "srv-b", 5*time.Minute)
		if _, err := a.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		if err := a.RecoverAt(a.ctx, "v1", layout.Restore{At: layout.At{VolumeID: h.VolumeID, Gen: h.Gen}, History: h.History(), OldHolder: h.Holder, Fenced: layout.FencedOff}); err != nil {
			t.Fatal(err)
		}
		bubbleTimePasses(t, "an hour", time.Hour)
		a.requireAge(t, "restored and idle for an hour", "saved", 0)
	})
}

// The answer of a save is lost, and it has landed. The process knows when the
// content of that save was fixed.
func TestUnsavedAgeAfterALostAnswer(t *testing.T) {
	ageTest(t, func(t *testing.T) {
		a := newAged(t, t.TempDir(), 5*time.Minute)
		a.write(t, 1)
		a.command(t)
		a.write(t, 2)
		bubbleTimePasses(t, "a minute", time.Minute)
		lose := func() { a.f.armed.Store(true) } // the next record write is the commit
		a.b.after.Store(&lose)
		if _, err := a.CutVolume(a.ctx, "v1", 0); err == nil {
			t.Fatal("setup: the save whose answer is lost was answered")
		}
		a.requireAge(t, "while that save is open", "within", time.Minute)
		a.f.readsFailing.Store(false)
		a.write(t, 3)
		a.b.away.Store(true) // the next save settles the open one and cannot upload
		bubbleTimePasses(t, "7 minutes", 7*time.Minute)
		a.requireAge(t, "7 minutes after the save that landed", "within", 7*time.Minute)
	})
}

// A start with writes that are not saved: the age is not known, and says so.
func TestUnsavedAgeAfterAnUncleanStart(t *testing.T) {
	ageTest(t, func(t *testing.T) {
		root := t.TempDir()
		a := newAged(t, root, 5*time.Minute)
		a.write(t, 1)
		_ = a.Close() // no last save: as after a kill
		a.b.away.Store(true)
		a.DurableProvider = a.provider(t, root, "srv-a", 5*time.Minute)
		quietOpen(t, a.ctx, a.DurableProvider, a.ref, quietRecord(t, a.ctx, a.cat, a.ref).Gen)
		bubbleTimePasses(t, "9 minutes", 9*time.Minute)
		if g := a.requireAge(t, "9 minutes after the start", "not_known", 9*time.Minute); g.LimitSeconds != 600 {
			t.Errorf("the limit is %d s; want 600", g.LimitSeconds)
		}
		bubbleTimePasses(t, "2 minutes", 2*time.Minute)
		if g := a.requireAge(t, "11 minutes after the start", "not_known", 11*time.Minute); !strings.Contains(g.Reason, "the last save failed at 2000-01-01T00:") {
			t.Errorf("an alarm with the reason %q; want the last save that failed, and when", g.Reason)
		}
		a.b.away.Store(false)
		bubbleTimePasses(t, "the next try", 6*time.Minute)
		a.requireAge(t, "after a save", "saved", 0)
	})
}

// The store is away: the state changes at L, not before, and has the reason.
func TestUnsavedAgeOverTheLimit(t *testing.T) {
	ageTest(t, func(t *testing.T) {
		a := newAged(t, t.TempDir(), 5*time.Minute)
		a.b.away.Store(true)
		bubbleTimePasses(t, "the first look", time.Second)
		a.write(t, 1)
		bubbleTimePasses(t, "10 minutes less 2 s", 10*time.Minute-2*time.Second)
		if g := a.requireAge(t, "just before the limit", "within", 10*time.Minute-2*time.Second); g.LimitSeconds != 600 {
			t.Errorf("the limit is %d s; want 600", g.LimitSeconds)
		}
		bubbleTimePasses(t, "3 s", 3*time.Second)
		if g := a.requireAge(t, "just after the limit", "over", 10*time.Minute+time.Second); !strings.Contains(g.Reason, "the last save failed at 2000-01-01T00:") {
			t.Errorf("over the limit, with the reason %q; want the last save that failed, and when", g.Reason)
		}
		a.b.away.Store(false)
		bubbleTimePasses(t, "the next try", 6*time.Minute)
		if g := a.requireAge(t, "the store is back", "saved", 0); g.Reason != "" {
			t.Errorf("saved, and still a reason: %s", g.Reason)
		}
	})
}

// A save takes 5 uploads of 27 s, and there is always a new write: 300 + 2 * 135 s.
func TestUnsavedAgeWithASlowStore(t *testing.T) {
	ageTest(t, func(t *testing.T) {
		a := newAged(t, t.TempDir(), 5*time.Minute)
		a.write(t, 0)
		a.command(t)
		a.b.takes.Store(int64(27 * time.Second))
		var most int64
		for i := range 120 { // 20 minutes
			for piece := range int64(5) {
				quietWrite(t, a.ctx, a.DurableProvider, piece*16*4096, byte(i))
			}
			bubbleTimePasses(t, "10 s", 10*time.Second)
			g := a.age(t)
			if most = max(most, g.Seconds); g.State != "within" {
				t.Fatalf("after %d s: %+v; want within", 10*(i+1), g)
			}
		}
		if most < 560 || most > 572 {
			t.Errorf("the largest age is %d s; want about 570", most)
		}
	})
}

// L = 1 h: one failure after something was sent does not bring the age over L
// when the store is back at once.
func TestUnsavedAgeAfterOneFailureWithALongLimit(t *testing.T) {
	ageTest(t, func(t *testing.T) {
		a := newAged(t, t.TempDir(), 50*time.Minute)
		a.write(t, 0)
		a.command(t)
		a.write(t, 1)
		quietWrite(t, a.ctx, a.DurableProvider, 16*4096, 1) // two pieces: one is sent, one fails
		a.b.fails.Store(1)
		for i := range 62 {
			bubbleTimePasses(t, "a minute", time.Minute)
			if g := a.age(t); g.LimitSeconds != 3600 || g.State == "over" {
				t.Fatalf("after %d minutes: %+v; want a limit of 3600 s and an age under it", i+1, g)
			}
		}
		if n := a.b.fails.Load(); n >= 0 {
			t.Fatal("no upload failed: the test shows nothing")
		}
		a.requireAge(t, "after the second try", "saved", 0)
	})
}

// The interval follows from the limit, or the limit from the interval.
func TestUnsavedLimitAndInterval(t *testing.T) {
	const m = time.Minute
	for _, c := range []struct {
		name            string
		cfg             ProviderConfig
		born            bool
		interval, limit time.Duration
		source          string
	}{
		{"nothing given", ProviderConfig{}, true, 5 * m, 10 * m, CutTimerNamedDefault},
		{"nothing given, not named", ProviderConfig{}, false, 0, 0, CutTimerDefault},
		{"L = 10 min", ProviderConfig{ChunkUnsavedLimit: 10 * m}, true, 5 * m, 10 * m, CutTimerFromLimit},
		{"L = 15 min", ProviderConfig{ChunkUnsavedLimit: 15 * m}, true, 7*m + 30*time.Second, 15 * m, CutTimerFromLimit},
		{"L = 1 h", ProviderConfig{ChunkUnsavedLimit: 60 * m}, false, 50 * m, 60 * m, CutTimerFromLimit},
		{"L = 1 day", ProviderConfig{ChunkUnsavedLimit: day}, true, day - 10*m, day, CutTimerFromLimit},
		{"T = 5 min", ProviderConfig{ChunkCaptureInterval: 5 * m}, true, 5 * m, 10 * m, CutTimerFromFlag},
		{"T = 1 day", ProviderConfig{ChunkCaptureInterval: day}, true, day, day + 10*m, CutTimerFromFlag},
		{"T = 0", ProviderConfig{ChunkCaptureIntervalSet: true}, true, 0, 0, CutTimerFromFlag},
	} {
		p := &DurableProvider{cfg: c.cfg}
		interval, source := p.cutTimerFor(c.born)
		if limit := p.unsavedLimit(interval); interval != c.interval || limit != c.limit || source != c.source {
			t.Errorf("%s: interval %s (%s), limit %s; want %s (%s), %s", c.name, interval, source, limit, c.interval, c.source, c.limit)
		}
	}
	for name, cfg := range map[string]ProviderConfig{
		"under 10 minutes":   {ChunkUnsavedLimit: 10*m - 1},
		"negative":           {ChunkUnsavedLimit: -m},
		"with an interval":   {ChunkUnsavedLimit: 60 * m, ChunkCaptureInterval: 5 * m, ChunkCaptureIntervalSet: true},
		"with the timer off": {ChunkUnsavedLimit: 60 * m, ChunkCaptureIntervalSet: true},
	} {
		cfg.Impl, cfg.StorageRoot = ImplWALStore, t.TempDir()
		if p, err := NewDurableProvider(cfg, noMaster); err == nil {
			_ = p.Close()
			t.Errorf("a limit %s was taken", name)
		}
	}
}

// With the timer off the age is told, and there is no limit and no alarm.
func TestUnsavedAgeWithTheTimerOff(t *testing.T) {
	ageTest(t, func(t *testing.T) {
		a := newAged(t, t.TempDir(), 0)
		a.write(t, 1)
		a.command(t)
		a.write(t, 2)
		bubbleTimePasses(t, "an hour", time.Hour)
		if g := a.requireAge(t, "an hour after the write", "within", time.Hour); g.LimitSeconds != 0 || g.Alarm || g.Reason != "" {
			t.Errorf("%+v; want no limit, no alarm, no reason", g)
		}
	})
}
