package durable_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/recovery"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"reflect"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Preserve the typed backend cause alongside the actual NVMe handler result.
// This test submits writes synchronously, so lastError has one caller.
type noFlushBackend struct {
	frontend.Backend
	lastError error
}

func (b *noFlushBackend) Write(ctx context.Context, offset int64, data []byte) (int, error) {
	n, err := b.Backend.Write(ctx, offset, data)
	b.lastError = err
	return n, err
}

// boundedRead runs get and waits for it no later than deadline: ok is false
// when the read is still blocked then (it may be waiting for a store lock that
// a stalled checkpoint publication holds); the read then finishes on its own.
func boundedRead(get func() uint64, deadline time.Time) (uint64, bool) {
	got := make(chan uint64, 1)
	go func() { got <- get() }()
	t := time.NewTimer(time.Until(deadline))
	defer t.Stop()
	select {
	case v := <-got:
		return v, true
	case <-t.C:
		return 0, false
	}
}

type passiveResult struct {
	cp          uint64    // the last checkpoint read
	lastInCycle time.Time // the last moment a flusher cycle was in progress
	blocked     bool      // a checkpoint read was still blocked at the deadline
}

// passiveCheckpointWait waits, with getters only, for the checkpoint to pass
// cpAtBusy. The window counts from the last moment a flusher cycle was in
// progress: a cycle slower than the window (a slow disk on a loaded host) is
// waited for, up to deadline; a completed cycle that did not advance the
// checkpoint does not extend it, so a flusher that cycles without reclaiming
// still fails within the window. Every read is bounded by deadline, so a
// read blocked behind a stalled store lock ends the wait there too.
func passiveCheckpointWait(getCP func() uint64, flushing func() bool, cpAtBusy, target uint64, deadline time.Time, window time.Duration) passiveResult {
	r := passiveResult{cp: cpAtBusy, lastInCycle: time.Now()}
	for cpAtBusy < target && r.cp <= cpAtBusy && time.Since(r.lastInCycle) < window && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
		if !time.Now().Before(deadline) {
			break // the deadline passed while sleeping: no read is started past it
		}
		v, ok := boundedRead(getCP, deadline)
		if !ok {
			r.blocked = true
			return r
		}
		r.cp = v
		if flushing() {
			r.lastInCycle = time.Now()
		}
	}
	return r
}

// storeView is what the no-Flush check observes, with getters only.
// checkpoint and next take the store lock (CheckpointLSN, NextLSN); flushing
// reads atomic flusher counters.
type storeView struct {
	checkpoint, next func() uint64
	flushing         func() bool
}

// storeSnap is one bounded observation. When ok is false a read was still
// blocked at its deadline and cp and next are unavailable, never re-read.
type storeSnap struct {
	cp, next uint64
	ok       bool
	at       time.Time
}

func (s storeSnap) String() string {
	if !s.ok {
		return fmt.Sprintf("cp=unavailable next=unavailable (a store read blocked, %v ago)", time.Since(s.at).Round(time.Millisecond))
	}
	return fmt.Sprintf("cp=%d next=%d", s.cp, s.next)
}

// snapshot reads the checkpoint and the next LSN, each bounded by deadline.
func (v storeView) snapshot(deadline time.Time) storeSnap {
	cp, ok := boundedRead(v.checkpoint, deadline)
	if !ok {
		return storeSnap{at: time.Now()}
	}
	next, ok := boundedRead(v.next, deadline)
	if !ok {
		return storeSnap{at: time.Now()}
	}
	return storeSnap{cp: cp, next: next, ok: true, at: time.Now()}
}

// busyCheck is the outcome of the first busy write's passive check.
type busyCheck struct {
	atBusy storeSnap // the checkpoint at the busy write, and the next LSN for the target
	wait   passiveResult
	waited time.Duration
	failed string // empty when the check passed
}

func (c busyCheck) String() string {
	return fmt.Sprintf("wait=%v atBusy: %v cpObserved=%d, last in a cycle %v ago, read blocked=%v", c.waited, c.atBusy, c.wait.cp, time.Since(c.wait.lastInCycle), c.wait.blocked)
}

// passiveBusyCheck is the first busy write's check: with getters only, the
// checkpoint must pass its value at the busy write before the window ends.
// Every store observation, including the target, is bounded by deadline.
func passiveBusyCheck(v storeView, deadline time.Time, window time.Duration) busyCheck {
	start := time.Now()
	c := busyCheck{atBusy: v.snapshot(deadline)}
	c.wait.lastInCycle = start
	if !c.atBusy.ok {
		c.waited = time.Since(start)
		c.failed = "a store read at the busy write blocked past the write's retry deadline (a store lock held)"
		return c
	}
	target := c.atBusy.next - 1
	c.wait = passiveCheckpointWait(v.checkpoint, v.flushing, c.atBusy.cp, target, deadline, window)
	c.waited = time.Since(start)
	if c.atBusy.cp < target && c.wait.cp <= c.atBusy.cp {
		c.failed = "the checkpoint did not advance without another write"
		if c.wait.blocked {
			c.failed = "a checkpoint read blocked past the write's retry deadline (a store lock held)"
		}
	}
	return c
}

// lockedStore models the store's lock-taking getters: the first free reads
// answer at once, later ones take mu, which a test holds as a stalled
// checkpoint publication would.
type lockedStore struct {
	mu       sync.RWMutex
	free     int32
	reads    atomic.Int32
	finished atomic.Int32
	cp, next atomic.Uint64
}

func (s *lockedStore) get(v *atomic.Uint64) func() uint64 {
	return func() uint64 {
		defer s.finished.Add(1)
		if s.reads.Add(1) > s.free {
			s.mu.RLock()
			defer s.mu.RUnlock()
		}
		return v.Load()
	}
}

func (s *lockedStore) view() storeView {
	return storeView{checkpoint: s.get(&s.cp), next: s.get(&s.next), flushing: func() bool { return true }}
}

// join waits, bounded, for every read started to return (call it after mu is
// released): a read left running would outlive the test.
func (s *lockedStore) join(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for s.finished.Load() != s.reads.Load() {
		if time.Now().After(deadline) {
			t.Fatalf("store reads did not return after the lock was released: started=%d finished=%d", s.reads.Load(), s.finished.Load())
		}
		time.Sleep(time.Millisecond)
	}
}

// heldUntil holds s.mu until release (nil: never), or until the test ends,
// and at the end joins every read it held.
func heldUntil(t *testing.T, s *lockedStore, release <-chan struct{}) {
	s.mu.Lock()
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-release:
		case <-stop:
		}
		s.mu.Unlock()
	}()
	t.Cleanup(func() { close(stop); <-done; s.join(t) })
}

// The passive wait waits for a read held behind the store lock: one released
// before the deadline returns the advanced checkpoint, not blocked; one held
// past it ends the wait at the deadline, not before. A flusher reported in a
// cycle the whole time does not extend the wait past the deadline.
func TestPassiveCheckpointWaitIsBoundedByItsDeadline(t *testing.T) {
	const bound = 300 * time.Millisecond
	const early = bound - 50*time.Millisecond // tolerant lower bound
	const late = bound + 200*time.Millisecond
	inCycle := func() bool { return true }

	t.Run("released before the deadline", func(t *testing.T) {
		s := &lockedStore{}
		s.cp.Store(5)
		release := make(chan struct{})
		heldUntil(t, s, release)
		start := time.Now()
		time.AfterFunc(bound/3, func() { s.cp.Store(7); close(release) })
		r := passiveCheckpointWait(s.get(&s.cp), inCycle, 5, 9, start.Add(bound), 10*time.Second)
		if took := time.Since(start); r.blocked || r.cp != 7 || took < bound/3-20*time.Millisecond || took >= bound {
			t.Fatalf("a read released at %v: blocked=%v cp=%d after %v, want cp=7 not blocked before the %v deadline", bound/3, r.blocked, r.cp, took, bound)
		}
	})
	t.Run("held past the deadline", func(t *testing.T) {
		s := &lockedStore{free: 1} // the first read answers; later ones wait for the lock
		s.cp.Store(5)
		heldUntil(t, s, nil)
		start := time.Now()
		r := passiveCheckpointWait(s.get(&s.cp), inCycle, 5, 9, start.Add(bound), 10*time.Second)
		if took := time.Since(start); !r.blocked || r.cp != 5 || took < early || took > late {
			t.Fatalf("a read held behind the lock: blocked=%v cp=%d after %v, want blocked at the %v deadline", r.blocked, r.cp, took, bound)
		}
	})
	t.Run("never advances", func(t *testing.T) {
		start := time.Now()
		r := passiveCheckpointWait(func() uint64 { return 5 }, inCycle, 5, 9, start.Add(bound), 10*time.Second)
		if took := time.Since(start); r.blocked || r.cp != 5 || took < early || took > late {
			t.Fatalf("a checkpoint that never advances with a flusher always in a cycle: blocked=%v cp=%d after %v, want the %v deadline", r.blocked, r.cp, took, bound)
		}
	})
}

// The busy path itself, with the store lock held across the deadline at each
// of its observations (the checkpoint at the busy write, the target, a read in
// the wait), fails at the deadline and formats its report without a store
// read; released early, it passes with the advanced checkpoint.
func TestPassiveBusyCheckWithTheStoreLockHeld(t *testing.T) {
	const bound = 300 * time.Millisecond
	for _, tc := range []struct {
		name string
		free int32
	}{{"at the busy checkpoint read", 0}, {"at the target read", 1}, {"in the wait", 2}} {
		t.Run(tc.name, func(t *testing.T) {
			s := &lockedStore{free: tc.free}
			s.cp.Store(5)
			s.next.Store(10)
			heldUntil(t, s, nil)
			start := time.Now()
			c := passiveBusyCheck(s.view(), start.Add(bound), 10*time.Second)
			report := c.String()
			took := time.Since(start)
			if c.failed == "" || took < bound-50*time.Millisecond || took > bound+200*time.Millisecond {
				t.Fatalf("lock held %s: failed=%q after %v (%s), want a failure at the %v deadline", tc.name, c.failed, took, report, bound)
			}
			if tc.free < 2 && (c.atBusy.ok || !bytes.Contains([]byte(report), []byte("cp=unavailable"))) {
				t.Fatalf("lock held %s: the report must say unavailable: %s", tc.name, report)
			}
			if tc.free == 2 && (!c.wait.blocked || c.atBusy.cp != 5 || c.atBusy.next != 10) {
				t.Fatalf("lock held %s: %s", tc.name, report)
			}
		})
	}
	t.Run("released before the deadline", func(t *testing.T) {
		s := &lockedStore{free: 2}
		s.cp.Store(5)
		s.next.Store(10)
		release := make(chan struct{})
		heldUntil(t, s, release)
		start := time.Now()
		time.AfterFunc(bound/3, func() { s.cp.Store(7); close(release) })
		c := passiveBusyCheck(s.view(), start.Add(bound), 10*time.Second)
		if c.failed != "" || c.wait.blocked || c.wait.cp != 7 || time.Since(start) >= bound {
			t.Fatalf("lock released at %v: failed=%q %s", bound/3, c.failed, c)
		}
	})
}

// Public provider + actual NVMe handler, file-backed v3 with the default
// 64 MiB WAL. No injected I/O failures, private selector, or flusher control.
func TestWALStoreChunkV3_NoClientFlushBurst(t *testing.T) {
	for _, mode := range []storage.WMode{storage.WModeLagged, storage.WModeStrict} {
		t.Run(fmt.Sprintf("mode-%d", mode), func(t *testing.T) {
			runNoClientFlushBurst(t, mode)
		})
	}
}
func runNoClientFlushBurst(t *testing.T, mode storage.WMode) {
	const total = 400 * 1024 * 1024
	const transfer = 128 * 1024
	ctx := context.Background()
	fixture := testutil.NewLayoutFixture(t, "v1", (1<<30)/4096, 1024)
	cfg := durable.ProviderConfig{
		Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096,
		NumBlocks: (1 << 30) / 4096, ChunkBlocks: 1024, ChunkCaptureInterval: 0,
	}
	fixture.Configure(&cfg)
	p, err := durable.NewDurableProvider(cfg, v1View())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Close(); err != nil {
			t.Logf("close: %v", err)
		}
	})
	s, err := p.EnsureStorage("v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = p.RecoverVolume(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	be, err := p.Open(ctx, "v1")
	if err != nil {
		t.Fatal(err)
	}
	before, found, err := fixture.Catalog.ReadHead(ctx, fixture.Ref)
	if err != nil || !found {
		t.Fatalf("initial layout HEAD: found=%v err=%v", found, err)
	}
	ws := s.(*storage.WALStore)
	if err := ws.SetWMode(mode); err != nil {
		t.Fatal(err)
	}
	// Getters only: no Write, Sync, NotifyUrgent or Close may drive progress
	// before the first retry. Inside the write loop the store is observed only
	// through bounded reads, so a held store lock cannot outlast a deadline.
	view := storeView{checkpoint: ws.CheckpointLSN, next: ws.NextLSN, flushing: func() bool {
		fi := ws.FlusherInstrumentation()
		return fi.CyclesStarted > fi.CyclesSucceeded+fi.CyclesFailed
	}}
	syncsBefore := ws.WALSyncCount()
	var durations []time.Duration
	busyCount := 0
	t.Logf("before HEAD gen=%d cp=%d next=%d retention=%d", before.Gen, ws.CheckpointLSN(), ws.NextLSN(), ws.RecoveryRetentionLSNs())
	recorded := &noFlushBackend{Backend: be}
	h := nvme.NewIOHandler(nvme.HandlerConfig{Backend: recorded, BlockSize: 4096, VolumeSize: 1 << 30})
	data := make([]byte, transfer)
	start := time.Now()
	for off := 0; off < total; off += transfer {
		for i := range data {
			if i%8 == 0 {
				binary.LittleEndian.PutUint64(data[i:i+8], uint64(off+i))
			}
		}
		retryDeadline := time.Now().Add(30 * time.Second)
		snapBefore := view.snapshot(retryDeadline)
		last := snapBefore // diagnostics use the last observation, never a fresh read
		retried := false
		for {
			writeStart := time.Now()
			r := h.Handle(ctx, nvme.IOCommand{Opcode: 0x01, NSID: 1, SLBA: uint64(off / 4096), NLB: transfer / 4096, Data: data})
			elapsed := time.Since(writeStart)
			durations = append(durations, elapsed)
			if elapsed >= 5*time.Second || time.Since(start) >= 2*time.Minute || time.Now().After(retryDeadline) {
				dump := make([]byte, 2<<20)
				n := runtime.Stack(dump, true)
				t.Logf("TIMEOUT STACKS\n%s", dump[:n])
				t.Fatalf("NO FLUSH exceeded wait bound bytes=%d attempt=%v total=%v busy=%d result=%+v last observed %v", off, elapsed, time.Since(start), busyCount, r, last)
			}
			if r.AsError() == nil {
				if retried {
					t.Logf("NO FLUSH resumed bytes=%d before: %v now: %v syncs=%d busy=%d", off, snapBefore, view.snapshot(retryDeadline), ws.WALSyncCount(), busyCount)
				}
				break
			}
			if !errors.Is(recorded.lastError, frontend.ErrBackendBusy) || r.SCT != nvme.SCTGeneric || r.SC != nvme.SCNamespaceNotReady {
				t.Fatalf("NO FLUSH non-retryable write bytes=%d result=%+v cause=%v", off, r, recorded.lastError)
			}
			busyCount++
			retried = true
			last = view.snapshot(retryDeadline)
			t.Logf("NO FLUSH retry bytes=%d busy=%d attempt=%v %v syncs=%d", off, busyCount, elapsed, last, ws.WALSyncCount())
			if busyCount == 1 {
				c := passiveBusyCheck(view, retryDeadline, 10*time.Second)
				fi := ws.FlusherInstrumentation()
				t.Logf("NO FLUSH passive bytes=%d before: %v %v flusher: cycles started=%d succeeded=%d failed=%d max=%v", off, snapBefore, c, fi.CyclesStarted, fi.CyclesSucceeded, fi.CyclesFailed, time.Duration(fi.CycleMaxDurationNanos))
				if c.failed != "" {
					t.Fatalf("NO FLUSH passive check: %s: bytes=%d busy=%d %v", c.failed, off, busyCount, c)
				}
			}
			// Retry the identical command; no caller Flush drives reclamation.
			time.Sleep(25 * time.Millisecond)
		}
		if (off+transfer)%(16*1024*1024) == 0 {
			t.Logf("NO FLUSH progress bytes=%d elapsed=%v %v", off+transfer, time.Since(start), view.snapshot(time.Now().Add(5*time.Second)))
		}
	}
	// The expected bytes come from the submitted pattern, not another reader.
	for off := 0; off < total; off += transfer {
		got := make([]byte, transfer)
		n, err := be.Read(ctx, int64(off), got)
		if err != nil {
			t.Fatalf("readback at%d: %v", off, err)
		}
		if n != transfer {
			t.Fatalf("short readback at%d: %d", off, n)
		}
		for i := 0; i < len(got); i += 8 {
			if value := binary.LittleEndian.Uint64(got[i : i+8]); value != uint64(off+i) {
				t.Fatalf("readback offset%d got%d", off+i, value)
			}
		}
	}

	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	batches := ws.WALSyncCount() - syncsBefore
	fsyncs := batches
	if mode == storage.WModeStrict {
		fsyncs *= 2
	}
	t.Logf("COST mode=%d bytes=%d busy=%d pressureBatches=%d internalFsyncsPerGiB=%.2f attemptP99=%v maxAttempt=%v", mode, total, busyCount, batches, float64(fsyncs)/(float64(total)/(1<<30)), durations[(len(durations)-1)*99/100], durations[len(durations)-1])
	after, found, err := fixture.Catalog.ReadHead(ctx, fixture.Ref)
	if err != nil || !found {
		t.Fatalf("final layout HEAD: found=%v err=%v", found, err)
	}
	st := p.DurableStatuses()
	if !reflect.DeepEqual(after, before) {
		t.Fatalf("remote moved without explicit cut: before=%+v after=%+v", before, after)
	}
	if len(st) != 1 || st[0].Chunk == nil || st[0].Chunk.Stats.CutsOK != 0 {
		t.Fatalf("unexpected cuts: %+v", st)
	}
	if ws.CheckpointLSN() == 0 || st[0].WriteProfile.WALAppendWrapCount == 0 {
		t.Fatal("no checkpoint or physical wrap observed")
	}
	t.Logf("after HEAD gen=%d cp=%d next=%d wraps=%d cuts=%d", after.Gen, ws.CheckpointLSN(), ws.NextLSN(), st[0].WriteProfile.WALAppendWrapCount, st[0].Chunk.Stats.CutsOK)

}

// Actual RF2 coordinator pins retained history even after an internal fsync.
// Expiry is retryable; ending the session restores local no-Flush progress.
func TestWALStoreChunkV3NoFlushWithActiveRF2CatchupPin(t *testing.T) {
	ctx := context.Background()
	fixture := testutil.NewLayoutFixture(t, "v1", 1<<18, 1024)
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 1 << 18, ChunkBlocks: 1024}
	fixture.Configure(&cfg)
	p, err := durable.NewDurableProvider(cfg, v1View())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	s, err := p.EnsureStorage("v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = p.RecoverVolume(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	be, err := p.Open(ctx, "v1")
	if err != nil {
		t.Fatal(err)
	}
	ws := s.(*storage.WALStore)
	c := recovery.NewPeerShipCoordinator()
	if err := c.StartSession("r2", 1, 0, 0); err != nil {
		t.Fatal(err)
	}
	ws.SetRecycleFloorSource(c)
	recorded := &noFlushBackend{Backend: be}
	h := nvme.NewIOHandler(nvme.HandlerConfig{Backend: recorded, BlockSize: 4096, VolumeSize: 1 << 30})
	data := bytes.Repeat([]byte{0x5a}, 128*1024)
	var stalled bool
	for off := 0; off < 80*1024*1024; off += len(data) {
		start := time.Now()
		r := h.Handle(ctx, nvme.IOCommand{Opcode: 1, NSID: 1, SLBA: uint64(off / 4096), NLB: 32, Data: data})
		if r.AsError() != nil {
			if r.SCT != nvme.SCTGeneric || r.SC != nvme.SCNamespaceNotReady || time.Since(start) >= 5*time.Second {
				t.Fatalf("pin wait status=%+v elapsed=%v", r, time.Since(start))
			}
			stalled = true
			break
		}
	}
	if !stalled || ws.CheckpointLSN() != 0 {
		t.Fatalf("pin did not constrain checkpoint: stalled=%v cp=%d", stalled, ws.CheckpointLSN())
	}
	count := 0
	if err := ws.ScanLBAs(1, func(e storage.RecoveryEntry) error {
		count++
		if !bytes.Equal(e.Data, bytes.Repeat([]byte{0x5a}, 4096)) {
			return fmt.Errorf("pinned catch-up bytes changed")
		}
		return nil
	}); err != nil || count == 0 {
		t.Fatalf("retained catch-up records=%d err=%v", count, err)
	}
	c.EndSession("r2")
	retryDeadline := time.Now().Add(30 * time.Second)
	busy := 0
	for {
		start := time.Now()
		r := h.Handle(ctx, nvme.IOCommand{Opcode: 1, NSID: 1, SLBA: 20000, NLB: 32, Data: data})
		if time.Since(start) >= 5*time.Second || time.Now().After(retryDeadline) {
			t.Fatalf("released pin exceeded bound: attempt=%v busy=%d result=%+v", time.Since(start), busy, r)
		}
		if r.AsError() == nil {
			break
		}
		if !errors.Is(recorded.lastError, frontend.ErrBackendBusy) || r.SCT != nvme.SCTGeneric || r.SC != nvme.SCNamespaceNotReady {
			t.Fatalf("non-retryable released-pin write: %+v cause=%v", r, recorded.lastError)
		}
		busy++
		time.Sleep(25 * time.Millisecond)
	}
	got := make([]byte, len(data))
	if n, err := be.Read(ctx, 20000*4096, got); err != nil || n != len(got) || !bytes.Equal(got, data) {
		t.Fatalf("released-pin readback n=%d err=%v", n, err)
	}
	if ws.CheckpointLSN() == 0 {
		t.Fatal("released pin did not permit checkpoint progress")
	}
	t.Logf("released pin completed: busy=%d checkpoint=%d", busy, ws.CheckpointLSN())
}
