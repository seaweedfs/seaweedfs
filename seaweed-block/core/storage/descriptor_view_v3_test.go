package storage

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// holdSlotFsync makes the next fsync of a descriptor slot wait at gate.
func holdSlotFsync(s *WALStore, gate *waits.Gate) {
	p := s.v3.pub
	p.descMu.Lock()
	defer p.descMu.Unlock()
	fsync := p.io.fsync
	var first sync.Once
	p.io.fsync = func() error {
		first.Do(gate.Arrive)
		return fsync()
	}
}

// A Sync publishes a descriptor slot and holds the publisher until the slot's
// fsync ends. A write reads the descriptor with the store lock held: if it
// waited there, it and every read and write behind it would wait for the fsync
// of a Sync that none of them asked for. A checkpoint that captures the map
// does wait for the end of the publication, but not with the store lock held.
func TestAWriteAndAReadDoNotWaitForTheFsyncOfASync(t *testing.T) {
	ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
	defer cancel()
	s, err := CreateWALStore(filepath.Join(t.TempDir(), "store.bin"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	block := bytes.Repeat([]byte{7}, 4096)
	if _, err := s.Write(0, block); err != nil {
		t.Fatal(err)
	}

	gate := waits.NewGate(t)
	holdSlotFsync(s, gate)
	synced := make(chan error, 1)
	go func() {
		_, err := s.Sync()
		synced <- err
	}()
	if err := gate.Arrived(ctx, "the fsync of the Sync"); err != nil {
		t.Fatal(err)
	}
	captured := make(chan error, 1)
	go func() {
		prepared, err := s.prepareOwnedMapCheckpointV3(0)
		prepared.abandonV3()
		captured <- err
	}()
	if err := waits.Absent(ctx, "a map captured before the publication has ended", 100*time.Millisecond, func() bool { return len(captured) > 0 }); err != nil {
		t.Error(err)
	}

	done := make(chan error, 1)
	go func() {
		if _, err := s.Write(1, block); err != nil {
			done <- err
			return
		}
		got, err := s.Read(1)
		if err == nil && !bytes.Equal(got, block) {
			err = errors.New("the read did not return the write")
		}
		done <- err
	}()
	during, stop := waits.Deadline(t, ctx, 5*time.Second)
	defer stop()
	ioErr, waitErr := waits.Recv(during, "a write and a read while the fsync runs", done)
	gate.Release()
	if waitErr != nil {
		t.Fatal(waitErr)
	}
	if ioErr != nil {
		t.Fatal(ioErr)
	}
	for what, end := range map[string]chan error{"the Sync": synced, "the capture": captured} {
		if err, waitErr := waits.Recv(ctx, what, end); waitErr != nil || err != nil {
			t.Fatal(what, waitErr, err)
		}
	}
}

// A checkpoint that begins while the chunk layer publishes a map is made from
// that map. The map before it is released with the next publication, and a
// checkpoint made from it would be refused.
func TestACheckpointBesideAMapPublicationIsNotRefused(t *testing.T) {
	ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
	defer cancel()
	s, _ := newMappedCheckpointStoreV3(t)
	writeSynced(t, s, 1, 1)
	if err := s.writeExtentUnlocked(1, blk(1)); err != nil {
		t.Fatal(err)
	}
	v := s.v3
	layers, err := s.prepareOwnedMapCheckpointV3(0)
	if err != nil {
		t.Fatal(err)
	}
	publishing, preparing := waits.NewGate(t), waits.NewGate(t)
	holdSlotFsync(s, publishing)
	published, checkpointed := make(chan error, 1), make(chan error, 1)
	go func() {
		v.syncMu.Lock()
		defer v.syncMu.Unlock()
		_, err := v.pub.publishMapV3(&s.mu, nil, layers, func(*descriptorV3) error { return nil })
		published <- err
	}()
	if err := publishing.Arrived(ctx, "the fsync of the layer's publication"); err != nil {
		t.Fatal(err)
	}
	v.ownedMap.testBeforeLiveSnapshot = preparing.Arrive
	go func() {
		_, err := s.publishCheckpointV3(1, false, v.recoverGen.Load())
		checkpointed <- err
	}()
	if err := waits.Absent(ctx, "a checkpoint before that publication has ended", 100*time.Millisecond, func() bool { return len(checkpointed) > 0 }); err != nil {
		t.Error(err)
	}
	publishing.Release()
	if err, waitErr := waits.Recv(ctx, "the layer's publication", published); waitErr != nil || err != nil {
		t.Fatal(waitErr, err)
	}
	if err := preparing.Arrived(ctx, "the preparation of the checkpoint's map"); err != nil {
		t.Fatal(err)
	}
	writeSynced(t, s, 2, 2) // the next publication
	preparing.Release()
	if err, waitErr := waits.Recv(ctx, "the checkpoint", checkpointed); waitErr != nil || err != nil {
		t.Fatal(waitErr, err)
	}
	if cp := v.pub.current().CheckpointLSN; cp != 1 {
		t.Fatalf("checkpoint at %d, want 1", cp)
	}
}

// Until a publication has ended, readers get the state before it, whose reuse
// floor is not above the tail of anything that either slot may hold on disk.
func TestDescriptorV3ReadersGetTheStateBeforeAPublicationUntilItEnds(t *testing.T) {
	h := newDescHarnessV3(t)
	type view struct {
		tail, floor uint64
		ok          bool
	}
	read := func() view {
		d, floor, ok := h.pub.walSnapshotV3()
		if d != h.pub.current() {
			t.Error("walSnapshotV3 and current do not name the same descriptor")
		}
		return view{d.RetainedTail, floor, ok}
	}
	var during view
	h.afterFsync = func() {
		got := make(chan view, 1)
		go func() { got <- read() }()
		ctx, cancel := waits.Deadline(t, context.Background(), 5*time.Second)
		defer cancel()
		var err error
		if during, err = waits.Recv(ctx, "a reader, while the slot is in its fsync", got); err != nil {
			t.Error(err)
		}
	}
	step := func(what string, publish func() error, wantDuring, wantAfter view) {
		t.Helper()
		if err := publish(); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if after := read(); during != wantDuring || after != wantAfter {
			t.Fatalf("%s: readers got %+v while it ran and %+v after it, want %+v and %+v", what, during, after, wantDuring, wantAfter)
		}
	}
	step("a new tail", func() error {
		_, err := h.pub.publish(nil, nil, func(n *descriptorV3) error { n.RetainedTail, n.RetainedHead = 100, 100; return nil })
		return err
	}, view{0, 0, true}, view{100, 0, true}) // the other slot still names the old tail
	step("the rollover", func() error {
		_, err := h.pub.rolloverIfPinned()
		return err
	}, view{100, 0, true}, view{100, 100, true})

	boom := errors.New("injected fsync failure")
	h.fsyncErr.Store(&boom)
	if _, err := h.pub.publish(nil, nil, setW(9)); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the fsync failure", err)
	}
	if got := read(); got != (view{100, 0, false}) {
		t.Fatalf("after a failed publication readers get %+v, want no floor: the slot on disk is not known", got)
	}
}

// Readers get the map together with the descriptor that names it: from the bind
// on, and with the end of the publication of the next one.
func TestDescriptorV3ReadersGetThePublishedMap(t *testing.T) {
	x := newMapPublicationHarnessV3(t, 11)
	if v := x.h.pub.view.Load(); v.mapCurrent != x.initial || v.mapDomain != x.domain {
		t.Fatalf("after the bind readers get map %p with domain %p, want %p with %p", v.mapCurrent, v.mapDomain, x.initial, x.domain)
	}
	next := x.prepare(t, 12, 110)
	d, err := x.h.pub.publishMapV3(&x.h.storeMu, nil, next, func(n *descriptorV3) error { n.CheckpointLSN = 110; return nil })
	if err != nil {
		t.Fatal(err)
	}
	if v := x.h.pub.view.Load(); v.mapCurrent != next.candidate || v.cur != d {
		t.Fatalf("after its publication readers get map %p with generation %d, want %p with %d", v.mapCurrent, v.cur.MapGeneration, next.candidate, d.MapGeneration)
	}
}

// beforeLock runs start before the first Lock and rejected at each Unlock.
type beforeLock struct {
	sync.Locker
	start    func()
	rejected func()
	once     sync.Once
}

func (l *beforeLock) Lock()   { l.once.Do(l.start); l.Locker.Lock() }
func (l *beforeLock) Unlock() { l.Locker.Unlock(); l.rejected() }

// A map publication can begin when a capture has waited for the one before it
// and does not hold the store lock yet. The capture gets the new map too.
func TestACaptureWaitsForAMapPublicationThatBeginsBeforeItsLock(t *testing.T) {
	ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
	defer cancel()
	x := newMapPublicationHarnessV3(t, 11)
	next := x.prepare(t, 12, 110)
	inFsync := waits.NewGate(t)
	x.h.afterFsync = inFsync.Arrive
	published := make(chan error, 1)
	lock := &beforeLock{Locker: &x.h.storeMu, rejected: inFsync.Release, start: func() {
		go func() {
			_, err := x.h.pub.publishMapV3(&x.h.storeMu, nil, next, func(n *descriptorV3) error { n.CheckpointLSN = 110; return nil })
			published <- err
		}()
		if err := inFsync.Arrived(ctx, "the fsync of the map's publication"); err != nil {
			t.Error(err)
		}
	}}
	x.h.pub.lockSettled(lock)
	got := x.h.pub.view.Load().mapCurrent
	x.h.storeMu.Unlock()
	inFsync.Release()
	if err, waitErr := waits.Recv(ctx, "the map's publication", published); waitErr != nil || err != nil {
		t.Fatal(waitErr, err)
	}
	if got != next.candidate {
		t.Fatalf("captured map %p, want the published %p", got, next.candidate)
	}
}
