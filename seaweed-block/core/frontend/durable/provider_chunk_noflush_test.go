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

// The passive wait ends at its outer deadline even when a checkpoint read
// blocks behind a held store lock, and a flusher reported in a cycle the whole
// time does not extend it past the deadline.
func TestPassiveCheckpointWaitIsBoundedByItsDeadline(t *testing.T) {
	const bound = 300 * time.Millisecond
	release := make(chan struct{})
	defer close(release)
	reads := 0
	blockingGet := func() uint64 { // the first read answers; later ones wait for the lock
		if reads++; reads > 1 {
			<-release
		}
		return 5
	}
	inCycle := func() bool { return true }
	start := time.Now()
	r := passiveCheckpointWait(blockingGet, inCycle, 5, 9, start.Add(bound), 10*time.Second)
	if took := time.Since(start); !r.blocked || r.cp > 5 || took > bound+200*time.Millisecond {
		t.Fatalf("a read blocked behind a held lock: blocked=%v cp=%d after %s, want blocked at the %s deadline", r.blocked, r.cp, took, bound)
	}
	start = time.Now()
	r = passiveCheckpointWait(func() uint64 { return 5 }, inCycle, 5, 9, start.Add(bound), 10*time.Second)
	if took := time.Since(start); r.blocked || r.cp > 5 || took > bound+200*time.Millisecond {
		t.Fatalf("a checkpoint that never advances with a flusher always in a cycle: blocked=%v cp=%d after %s, want the %s deadline", r.blocked, r.cp, took, bound)
	}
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
		cpBefore := ws.CheckpointLSN()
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
				t.Fatalf("NO FLUSH exceeded wait bound bytes=%d attempt=%v total=%v busy=%d result=%+v cp=%d next=%d", off, elapsed, time.Since(start), busyCount, r, ws.CheckpointLSN(), ws.NextLSN())
			}
			if r.AsError() == nil {
				if retried {
					t.Logf("NO FLUSH resumed bytes=%d cp=%d->%d next=%d syncs=%d busy=%d", off, cpBefore, ws.CheckpointLSN(), ws.NextLSN(), ws.WALSyncCount(), busyCount)
				}
				break
			}
			if !errors.Is(recorded.lastError, frontend.ErrBackendBusy) || r.SCT != nvme.SCTGeneric || r.SC != nvme.SCNamespaceNotReady {
				t.Fatalf("NO FLUSH non-retryable write bytes=%d result=%+v cause=%v", off, r, recorded.lastError)
			}
			busyCount++
			retried = true
			t.Logf("NO FLUSH retry bytes=%d busy=%d attempt=%v cp=%d next=%d syncs=%d", off, busyCount, elapsed, ws.CheckpointLSN(), ws.NextLSN(), ws.WALSyncCount())
			if busyCount == 1 {
				passiveStart := time.Now()
				cpAtBusy, ok := boundedRead(ws.CheckpointLSN, retryDeadline)
				if !ok {
					t.Fatalf("NO FLUSH the checkpoint read blocked past the write's retry deadline (a store lock held): bytes=%d busy=%d", off, busyCount)
				}
				target := ws.NextLSN() - 1
				// Getters only: no Write, Sync, NotifyUrgent or Close may
				// drive progress before the first retry.
				flushing := func() bool {
					fi := ws.FlusherInstrumentation()
					return fi.CyclesStarted > fi.CyclesSucceeded+fi.CyclesFailed
				}
				w := passiveCheckpointWait(ws.CheckpointLSN, flushing, cpAtBusy, target, retryDeadline, 10*time.Second)
				fi := ws.FlusherInstrumentation()
				t.Logf("NO FLUSH passive bytes=%d wait=%v cpBefore=%d cpAtBusy=%d cpObserved=%d target=%d flusher: cycles started=%d succeeded=%d failed=%d max=%v, last in a cycle %v ago, read blocked=%v", off, time.Since(passiveStart), cpBefore, cpAtBusy, w.cp, target, fi.CyclesStarted, fi.CyclesSucceeded, fi.CyclesFailed, time.Duration(fi.CycleMaxDurationNanos), time.Since(w.lastInCycle), w.blocked)
				if cpAtBusy < target && w.cp <= cpAtBusy {
					t.Fatalf("NO FLUSH passive checkpoint did not advance without another write: bytes=%d cp=%d busy=%d (flusher in a cycle %v ago, cycles started=%d succeeded=%d failed=%d, read blocked=%v)", off, w.cp, busyCount, time.Since(w.lastInCycle), fi.CyclesStarted, fi.CyclesSucceeded, fi.CyclesFailed, w.blocked)
				}
			}
			// Retry the identical command; no caller Flush drives reclamation.
			time.Sleep(25 * time.Millisecond)
		}
		if (off+transfer)%(16*1024*1024) == 0 {
			t.Logf("NO FLUSH progress bytes=%d elapsed=%v cp=%d next=%d", off+transfer, time.Since(start), ws.CheckpointLSN(), ws.NextLSN())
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
