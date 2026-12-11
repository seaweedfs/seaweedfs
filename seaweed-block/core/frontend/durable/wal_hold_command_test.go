package durable

// CI qualification: run this package alongside the storage package tests.

import (
	"bytes"
	"context"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type holdCommandView struct{}

func (holdCommandView) Projection() frontend.Projection {
	return frontend.Projection{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, Healthy: true}
}

func holdCommandBackend(t *testing.T) *StorageBackend {
	t.Helper()
	s, err := storage.CreateWALStore(filepath.Join(t.TempDir(), "volume"), 256, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	b := NewStorageBackend(s, holdCommandView{}, frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})
	b.SetOperational(true, "ready")
	return b
}

type holdCommandObserver struct {
	called atomic.Bool
	first  func()
}

func (o *holdCommandObserver) Observe(ctx context.Context, _ uint32, _ uint64, _ []byte) error {
	if o.called.CompareAndSwap(false, true) {
		o.first()
	}
	return ctx.Err()
}
func (o *holdCommandObserver) ObserveBatch(ctx context.Context, _ uint32, _ []uint64, _ [][]byte) error {
	if o.called.CompareAndSwap(false, true) {
		o.first()
	}
	return ctx.Err()
}
func (o *holdCommandObserver) Sync(context.Context, uint64) error { return nil }

func TestWALHoldBudgetSurvivesNestedNVMeDispatch(t *testing.T) {
	b := holdCommandBackend(t)
	synctest.Test(t, func(t *testing.T) {
		if err := b.SetWriteObserver(&holdCommandObserver{first: func() { time.Sleep(6 * time.Second) }}); err != nil {
			t.Fatal(err)
		}
		b.SetWriteAckPolicy(WriteAckRequireObserverAck)
		h := nvme.NewIOHandler(nvme.HandlerConfig{Backend: b, BlockSize: 4096, VolumeSize: 256 * 4096, NSID: 1})
		ctx, cancel := frontend.WithBackendWriteBudget(context.Background(), time.Now(), b)
		defer cancel()
		got := h.Handle(ctx, nvme.IOCommand{Opcode: 1, NSID: 1, SLBA: 0, NLB: 1, Data: bytes.Repeat([]byte{7}, 4096)})
		if err := got.AsError(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestWALHoldReleasesAdmissionBeforeObserverAck(t *testing.T) {
	b := holdCommandBackend(t)
	synctest.Test(t, func(t *testing.T) {
		paused, resume := make(chan struct{}), make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(resume) }) }
		defer func() { release(); synctest.Wait() }()
		if err := b.SetWriteObserver(&holdCommandObserver{first: func() { close(paused); <-resume }}); err != nil {
			t.Fatal(err)
		}
		b.SetWriteAckPolicy(WriteAckRequireObserverAck)
		doneA, doneB := make(chan error, 1), make(chan error, 1)
		go func() { _, err := b.Write(context.Background(), 0, bytes.Repeat([]byte{1}, 128*4096)); doneA <- err }()
		<-paused
		go func() { _, err := b.Write(context.Background(), 192*4096, bytes.Repeat([]byte{2}, 4096)); doneB <- err }()
		synctest.Wait()
		select {
		case err := <-doneB:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("unrelated append blocked behind replica acknowledgement")
		}
		time.Sleep(6 * time.Second) // an observer delay is not WAL-pressure inactivity
		if st := b.storage.(*storage.WALStore).WALHoldStatus(); st.Degraded {
			t.Fatalf("non-pressure queue delay degraded reclaim: %+v", st)
		}
		release()
		synctest.Wait()
		if err := <-doneA; err != nil {
			t.Fatal(err)
		}
		got := make([]byte, 4096)
		if _, err := b.Read(context.Background(), 192*4096, got); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{2}, 4096)) {
			t.Fatalf("younger bytes were overwritten: %v", err)
		}
	})
}

func TestWALHoldDoesNotOwnAdmissionWhileWaitingForRMW(t *testing.T) {
	b := holdCommandBackend(t)
	synctest.Test(t, func(t *testing.T) {
		paused, resume := make(chan struct{}), make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(resume) }) }
		defer func() { release(); synctest.Wait() }()
		b.testBeforeRMWRead = func() { close(paused); <-resume }
		doneA, doneB := make(chan error, 1), make(chan error, 1)
		go func() { _, err := b.Write(context.Background(), 1, []byte{7}); doneA <- err }()
		<-paused
		go func() { _, err := b.Write(context.Background(), 4096, bytes.Repeat([]byte{9}, 4096)); doneB <- err }()
		synctest.Wait()
		select {
		case err := <-doneB:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("unrelated append blocked behind RMW read")
		}
		release()
		synctest.Wait()
		if err := <-doneA; err != nil {
			t.Fatal(err)
		}
	})
}
