package durable_test

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/host/volume"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// Save and wake (nvme.Target) with the real owner of the volume and its real
// store. The rules of the target are in core/frontend/nvme, save_wake_test.go.

var errNoSaveCall = errors.New("the target has no save or no wake call")

func save(tg *nvme.Target, right string) error {
	if s, ok := any(tg).(interface{ Save(right string) error }); ok {
		return s.Save(right)
	}
	return errNoSaveCall
}

func wake(tg *nvme.Target, expect, label string) (nvme.AttachedHost, error) {
	if w, ok := any(tg).(interface {
		Wake(expect, label string) (nvme.AttachedHost, error)
	}); ok {
		return w.Wake(expect, label)
	}
	return nvme.AttachedHost{}, errNoSaveCall
}

func mustRead(t *testing.T, b frontend.Backend, when string, want ...byte) {
	t.Helper()
	for i, tag := range want {
		got := make([]byte, 4096)
		if _, err := b.Read(context.Background(), int64(i+1)*4096, got); err != nil || !bytesEqual(got, block(tag)) {
			t.Errorf("%s: block %d: %v, or other bytes than %d", when, i+1, err, tag)
		}
	}
}

// Checkpoints of the running process, the first of which moves
// dirty blocks, do not end the mark and do not change the disk.
func TestSaveOutlivesCheckpoints(t *testing.T) {
	_, p, b := detachFixture(t)
	tg, record := attachTarget(t, p, p.ServingGate("v1"))
	a := mustAttach(t, tg, nvme.NoRight, "vm-a")
	before := record()
	if err := save(tg, a); err != nil {
		t.Errorf("save: %v", err)
	}
	for i := range 10 {
		if _, err := p.CutVolume(context.Background(), "v1", 0); err != nil {
			t.Fatalf("checkpoint %d while the machine sleeps: %v", i, err)
		}
	}
	mustRead(t, b, "before the wake", 1, 2)
	if s := tg.Right(); s.Right != a || s.Door != "saved" || record() != before {
		t.Errorf("after 10 checkpoints: %+v, the record is the same: %t; want right %s, saved", s, record() == before, a)
	}
	h, err := wake(tg, a, "vm-a")
	if err != nil || h.Right == a || h.HostNQN == "" {
		t.Errorf("wake: right %q, %v; want the next right and a name", h.Right, err)
	}
	mustRead(t, b, "after the wake", 1, 2)
}

// The schedule: the volume's own loop takes three snapshots when they are
// due, by the program's own callback, while the machine sleeps. The first one
// moves the dirty block.
func TestSaveOutlivesScheduledSnapshots(t *testing.T) {
	fixture := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
	var asleep atomic.Bool
	var p *durable.DurableProvider
	take := volume.ScheduledSnapshot(func(ctx context.Context, name, snapshot string, meta layout.SnapshotMeta) (chunkstore.SnapshotInfo, error) {
		_, err := p.SnapshotVolume(ctx, name, snapshot, meta)
		return chunkstore.SnapshotInfo{}, err
	}, 7)
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: pcBlocks, ChunkBlocks: pcChunkBlocks,
		ChunkSnapshotPeriod: 1100 * time.Millisecond, // a snapshot's name has its second
		ChunkScheduledSnapshot: func(ctx context.Context, id string, at time.Time, cut func(context.Context) (storage.ChunkHead, error)) error {
			if !asleep.Load() {
				return &durable.SnapshotSkip{Reason: "the machine is awake"}
			}
			return take(ctx, id, at, cut)
		}}
	fixture.Configure(&cfg)
	p, err := durable.NewDurableProvider(cfg, v1View())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	openRecovered(t, p)
	b, err := p.Open(context.Background(), "v1")
	if err != nil {
		t.Fatal(err)
	}
	for i, tag := range []byte{1, 2} {
		if _, err := b.Write(context.Background(), int64(i+1)*4096, block(tag)); err != nil {
			t.Fatal(err)
		}
	}
	tg, _ := attachTarget(t, p, p.ServingGate("v1"))
	a := mustAttach(t, tg, nvme.NoRight, "vm-a")
	if err := save(tg, a); err != nil {
		t.Errorf("save: %v", err)
	}
	scheduled := func() map[string]uint64 {
		taken := map[string]uint64{}
		for name, s := range layoutHead(t, fixture).Snapshots {
			if s.Meta.Class == layout.ClassScheduled {
				taken[name] = s.Gen
			}
		}
		return taken
	}
	if before := scheduled(); len(before) != 0 {
		t.Fatalf("setup: snapshots from before the save: %v", before)
	}
	asleep.Store(true)
	ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "three scheduled snapshots", 20*time.Millisecond, func(context.Context) (bool, error) { return len(scheduled()) >= 3, nil }); err != nil {
		t.Fatal(err)
	}
	t.Logf("taken while the machine sleeps: %v", scheduled())
	if s := tg.Right(); s.Right != a || s.Door != "saved" {
		t.Errorf("after the scheduled snapshots: %+v; want right %s, saved", s, a)
	}
	if h, err := wake(tg, a, "vm-a"); err != nil || h.Right == a || h.HostNQN == "" {
		t.Errorf("wake: right %q, %v; want the next right and a name", h.Right, err)
	}
	mustRead(t, b, "after the wake", 1, 2)
}

// The store stops for an error of a write while the machine sleeps.
func TestWakeAfterTheStoreHasStopped(t *testing.T) {
	_, p, b := detachFixture(t)
	tg, record := attachTarget(t, p, p.ServingGate("v1"))
	a := mustAttach(t, tg, nvme.NoRight, "vm-a")
	before := record()
	if err := save(tg, a); err != nil {
		t.Errorf("save: %v", err)
	}
	failStore(t, p, b)
	if h, err := wake(tg, a, "vm-a"); !errors.Is(err, nvme.ErrVolumeFaulted) || h != (nvme.AttachedHost{}) {
		t.Errorf("wake after the fault: right %q, %v; want %v", h.Right, err, nvme.ErrVolumeFaulted)
	}
	if err := save(tg, a); !errors.Is(err, nvme.ErrVolumeFaulted) {
		t.Errorf("save after the fault: %v; want %v", err, nvme.ErrVolumeFaulted)
	}
	if record() != before {
		t.Error("the refused wake stored a new right")
	}
}

// unsynced writes a block, so that the next sync has something to do.
func unsynced(t *testing.T, b frontend.Backend) {
	t.Helper()
	if _, err := b.Write(context.Background(), 12288, block(3)); err != nil {
		t.Fatal(err)
	}
}

// storeAtRest is the volume's open store without its flusher, which makes syncs of
// its own at any time: the next sync is the one of the save.
func storeAtRest(p *durable.DurableProvider) *storage.WALStore {
	ws := durable.StoreForTest(p, "v1")
	ws.DisableAutoFlushForRecoveryTest()
	return ws
}

// With the real store: the sync of the log fails for this save. The store
// has stopped for it, so the answer is the fault, now and at a wake.
func TestSaveWhoseDiskSyncFails(t *testing.T) {
	_, p, b := detachFixture(t)
	tg, _ := attachTarget(t, p, p.ServingGate("v1"))
	a := mustAttach(t, tg, nvme.NoRight, "vm-a")
	ws := storeAtRest(p)
	ws.WrapSyncForTest(func(func() error) error { return errInjected })
	unsynced(t, b)
	if err := ws.Stopped(); err != nil {
		t.Fatalf("setup: the store has stopped before the save: %v", err)
	}
	if err := save(tg, a); !errors.Is(err, nvme.ErrVolumeFaulted) {
		t.Errorf("save whose sync fails: %v; want %v", err, nvme.ErrVolumeFaulted)
	}
	if err := ws.Stopped(); !errors.Is(err, errInjected) {
		t.Fatalf("the store has not stopped for the failed sync: %v", err)
	}
	if h, err := wake(tg, a, "vm-a"); !errors.Is(err, nvme.ErrVolumeFaulted) || h != (nvme.AttachedHost{}) {
		t.Errorf("wake after it: right %q, %v; want %v", h.Right, err, nvme.ErrVolumeFaulted)
	}
	if h, err := tg.Attach(a, "vm-a"); !errors.Is(err, nvme.ErrVolumeFaulted) || h != (nvme.AttachedHost{}) {
		t.Errorf("attach after it: right %q, %v; want %v", h.Right, err, nvme.ErrVolumeFaulted)
	}
	if err := save(tg, a); !errors.Is(err, nvme.ErrVolumeFaulted) {
		t.Errorf("save after it: %v; want %v", err, nvme.ErrVolumeFaulted)
	}
	if s := tg.Right(); s.Door != nvme.DoorFaulted {
		t.Errorf("show: %+v; want the door faulted", s)
	}
}

// The detach: one that comes while the real disk is at the sync of a save waits for it,
// and then goes on.
func TestDetachWaitsForTheSyncOfASave(t *testing.T) {
	remote, p, b := detachFixture(t)
	tg, _ := attachTarget(t, p, p.ServingGate("v1"))
	a := mustAttach(t, tg, nvme.NoRight, "vm-a")
	inside, hold := make(chan struct{}), make(chan struct{})
	enter, goOn := sync.OnceFunc(func() { close(inside) }), sync.OnceFunc(func() { close(hold) })
	defer goOn()
	storeAtRest(p).WrapSyncForTest(func(real func() error) error {
		enter()
		<-hold
		return real()
	})
	unsynced(t, b)
	saved, detached := make(chan error, 1), make(chan error, 1)
	go func() { saved <- save(tg, a) }()
	limit := time.After(30 * time.Second)
	select {
	case <-inside:
	case err := <-saved:
		t.Fatalf("the save did not sync the disk before its answer: %v", err)
	case <-limit:
		t.Fatal("the save did not come to its sync")
	}
	go func() {
		_, _, err := p.DetachVolume(context.Background(), "v1")
		detached <- err
	}()
	waitsIn(t, "the detach", "DetachVolume", "sync.(*Mutex).Lock")
	select {
	case err := <-detached:
		t.Fatalf("the detach (%v) did not wait for the sync of the save", err)
	case err := <-saved:
		t.Fatalf("the save was answered (%v) while the disk was at its sync", err)
	default:
	}
	if head := layoutHead(t, remote.fixture); head.State == layout.StateDetached {
		t.Fatal("the record is detached while a save is not over")
	}
	goOn()
	if err := within(t, saved, "the save"); err != nil {
		t.Errorf("the save: %v", err)
	}
	if err := within(t, detached, "the detach"); err != nil {
		t.Fatalf("the detach: %v", err)
	}
	if h, err := wake(tg, a, "vm-a"); !errors.Is(err, nvme.ErrTargetClosing) || h != (nvme.AttachedHost{}) {
		t.Errorf("wake after the detach: right %q, %v; want %v", h.Right, err, nvme.ErrTargetClosing)
	}
}

// The stop of the process: the close of the provider waits for the sync of
// a save. The volume serves no more, so the save is refused, however good its sync.
func TestCloseWaitsForTheSyncOfASave(t *testing.T) {
	_, p, b := detachFixture(t)
	tg, _ := attachTarget(t, p, p.ServingGate("v1"))
	a := mustAttach(t, tg, nvme.NoRight, "vm-a")
	inside, hold := make(chan struct{}), make(chan struct{})
	enter, goOn := sync.OnceFunc(func() { close(inside) }), sync.OnceFunc(func() { close(hold) })
	t.Cleanup(goOn) // before the close of the fixture
	storeAtRest(p).WrapSyncForTest(func(real func() error) error {
		enter()
		<-hold
		return real()
	})
	unsynced(t, b)
	saved, closed := make(chan error, 1), make(chan error, 1)
	go func() { saved <- save(tg, a) }()
	select {
	case <-inside:
	case <-time.After(30 * time.Second):
		t.Fatal("the save did not come to its sync")
	}
	go func() { closed <- p.Close() }()
	waitsIn(t, "the close", "(*DurableProvider).Close", "sync.(*WaitGroup).Wait")
	select {
	case err := <-closed:
		t.Fatalf("the close (%v) did not wait for the sync of the save", err)
	case err := <-saved:
		t.Fatalf("the save was answered (%v) while the disk was at its sync", err)
	default:
	}
	goOn()
	if err := within(t, saved, "the save"); !errors.Is(err, nvme.ErrTargetClosing) {
		t.Errorf("the save beside the close: %v; want %v", err, nvme.ErrTargetClosing)
	}
	if err := within(t, closed, "the close"); err != nil {
		t.Errorf("the close: %v", err)
	}
	if h, err := wake(tg, a, "vm-a"); err == nil || h != (nvme.AttachedHost{}) {
		t.Errorf("wake after the close: right %q, %v; want it refused", h.Right, err)
	}
}

// waitsIn returns when a goroutine stands in wait, called from in: it has
// arrived, and it is not only late.
func waitsIn(t *testing.T, what, in, wait string) {
	t.Helper()
	ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, what+" stands in "+wait, 5*time.Millisecond, func(context.Context) (bool, error) {
		all := make([]byte, 4<<20)
		for _, g := range strings.Split(string(all[:runtime.Stack(all, true)]), "\n\n") {
			if strings.Contains(g, in) && strings.Contains(g, wait) {
				return true, nil
			}
		}
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
}

func within(t *testing.T, c <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-c:
		return err
	case <-time.After(30 * time.Second):
		t.Fatalf("%s did not end", what)
		return nil
	}
}

// The part of this process: a detached volume is neither saved nor woken.
func TestSaveAndWakeAfterADetach(t *testing.T) {
	remote, p, _ := detachFixture(t)
	tg, _ := attachTarget(t, p, p.ServingGate("v1"))
	a := mustAttach(t, tg, nvme.NoRight, "vm-a")
	if err := save(tg, a); err != nil {
		t.Errorf("save: %v", err)
	}
	if _, _, err := p.DetachVolume(context.Background(), "v1"); err != nil {
		t.Fatalf("the detach of a saved volume: %v", err)
	}
	if head := layoutHead(t, remote.fixture); head.State != layout.StateDetached {
		t.Fatalf("setup: the record is %v", head.State)
	}
	if h, err := wake(tg, a, "vm-a"); !errors.Is(err, nvme.ErrTargetClosing) || h != (nvme.AttachedHost{}) {
		t.Errorf("wake after the detach: right %q, %v; want %v", h.Right, err, nvme.ErrTargetClosing)
	}
	if err := save(tg, a); !errors.Is(err, nvme.ErrTargetClosing) {
		t.Errorf("save after the detach: %v; want %v", err, nvme.ErrTargetClosing)
	}
}
