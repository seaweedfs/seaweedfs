package durable_test

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type admittingObserver struct {
	batchWriteObserverFunc
	refusal error
	asked   int
}

func (a *admittingObserver) AdmitWrite() error { a.asked++; return a.refusal }

// refusedForNow is a refusal of the kind that a volume without its quorum
// gives.
type refusedForNow struct{}

func (refusedForNow) Error() string     { return "no quorum" }
func (refusedForNow) TransientRefusal() {}

// A write that the replicas could not acknowledge now is refused, retryable,
// before it is in the log, however often the guest repeats it. Under
// best-effort nothing is asked.
func TestAWriteThatIsNotAdmittedLeavesNothingInTheLog(t *testing.T) {
	for _, factory := range logicalStorageFactories() {
		t.Run(factory.name, func(t *testing.T) {
			b, _, s := newTestBackend(t, factory, 16, 4096)
			observed := 0
			obs := &admittingObserver{refusal: refusedForNow{}, batchWriteObserverFunc: batchWriteObserverFunc{
				writeObserverFunc: writeObserverFunc{observe: func(context.Context, uint32, uint64, []byte) error { observed++; return nil }},
				observeBatch:      func(_ context.Context, _ uint32, lsns []uint64, _ [][]byte) error { observed += len(lsns); return nil },
			}}
			if err := b.SetWriteObserver(obs); err != nil {
				t.Fatal(err)
			}
			b.SetWriteAckPolicy(durable.WriteAckRequireObserverAck)
			ctx := t.Context()
			writes := []struct{ offset, size int64 }{{0, 4096}, {4096, 3 * 4096}, {512, 1024}} // a block, a batch, a part of a block
			before := s.NextLSN()
			for range 3 {
				for _, w := range writes {
					n, err := b.Write(ctx, w.offset, make([]byte, w.size))
					if n != 0 || !errors.Is(err, durable.ErrReplicationAckUnavailable) || frontend.ClassifyBackendError(ctx, err) != frontend.BackendErrorNotReady {
						t.Fatalf("a write of %d bytes that is not admitted: %d, %v; want 0 and a retryable refusal", w.size, n, err)
					}
				}
			}
			if next := s.NextLSN(); next != before || observed != 0 {
				t.Fatalf("9 refused writes: next LSN %d, was %d; %d blocks observed; want none in the log", next, before, observed)
			}
			obs.refusal = nil
			for _, w := range writes {
				if n, err := b.Write(ctx, w.offset, make([]byte, w.size)); err != nil || int64(n) != w.size {
					t.Fatalf("an admitted write of %d bytes: %d, %v", w.size, n, err)
				}
			}
			if next := s.NextLSN(); next != before+5 || observed != 5 {
				t.Fatalf("3 admitted writes of 5 blocks: next LSN %d, was %d; %d blocks observed", next, before, observed)
			}
			obs.asked, obs.refusal = 0, refusedForNow{}
			b.SetWriteAckPolicy(durable.WriteAckBestEffort)
			if _, err := b.Write(ctx, 0, make([]byte, 4096)); err != nil || obs.asked != 0 {
				t.Fatalf("a best-effort write: %v, asked %d times", err, obs.asked)
			}
		})
	}
}

// A store that has stopped is no wait for the replicas: the write ends with
// the store's fault, which a guest does not retry.
func TestAWriteToAStoppedStoreIsNotToldToRetry(t *testing.T) {
	for _, factory := range logicalStorageFactories() {
		t.Run(factory.name, func(t *testing.T) {
			b, _, s := newTestBackend(t, factory, 16, 4096)
			obs := &admittingObserver{batchWriteObserverFunc: batchWriteObserverFunc{
				writeObserverFunc: writeObserverFunc{observe: func(context.Context, uint32, uint64, []byte) error { return nil }},
				observeBatch:      func(context.Context, uint32, []uint64, [][]byte) error { return nil },
			}}
			if err := b.SetWriteObserver(obs); err != nil {
				t.Fatal(err)
			}
			b.SetWriteAckPolicy(durable.WriteAckRequireObserverAck)
			s.(*storage.WALStore).FailWALWritesForTest(errInjected)
			ctx := t.Context()
			for _, refusal := range []error{nil, refusedForNow{}} { // the first write stops the store
				obs.refusal = refusal
				n, err := b.Write(ctx, 0, make([]byte, 4096))
				if n != 0 || !errors.Is(err, errInjected) || frontend.ClassifyBackendError(ctx, err) != frontend.BackendErrorPermanent {
					t.Fatalf("refusal %v: %d, %v; want 0 and the permanent fault of the store", refusal, n, err)
				}
			}
		})
	}
}
