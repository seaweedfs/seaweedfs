package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The writes that a store numbers itself.
var localWrites = []struct {
	name  string
	write func(ctx context.Context, s *WALStore) error
}{
	{"write", func(ctx context.Context, s *WALStore) error { _, err := s.WriteContext(ctx, 1, blk('x')); return err }},
	{"batch", func(ctx context.Context, s *WALStore) error {
		_, err := s.WriteBatchContext(ctx, 1, [][]byte{blk('x'), blk('y')})
		return err
	}},
	{"rewrite", func(ctx context.Context, s *WALStore) error { _, _, err := s.RewriteBlock(ctx, 1, 0); return err }},
}

func TestAFencedStoreNumbersNoEntryItself(t *testing.T) {
	for _, tc := range localWrites {
		t.Run(tc.name, func(t *testing.T) {
			s := admissionPressureV3(t, 2)
			s.FenceLocalWrites()
			next := s.NextLSN()
			if err := tc.write(t.Context(), s); !errors.Is(err, ErrLocalWritesFenced) {
				t.Fatalf("a fenced store's own write: %v; want %v", err, ErrLocalWritesFenced)
			}
			if got := s.NextLSN(); got != next {
				t.Fatalf("the refused write moved the next LSN from %d to %d", next, got)
			}
			if err := s.ApplyEntry(3, blk('p'), next); err != nil {
				t.Fatalf("a primary's entry on a fenced store: %v", err)
			}
			s.AdmitLocalWrites()
			if err := tc.write(t.Context(), s); err != nil {
				t.Fatalf("after AdmitLocalWrites: %v", err)
			}
		})
	}
}

// A write that is admitted, but has no LSN yet, ends when the fence comes:
// where the log has room, and where it waits for room in a full log.
func TestALocalWriteThatWaitsEndsAtTheFence(t *testing.T) {
	for _, tc := range localWrites {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := waits.Deadline(t, t.Context(), 20*time.Second)
			defer cancel()
			s := admissionPressureV3(t, 2)
			s.admission = nil // the fast path would hold s.mu at the gate
			gate := waits.NewGate(t)
			s.testAfterAdmit = gate.Arrive
			next := s.NextLSN()
			ended := make(chan error, 1)
			go func() { ended <- tc.write(ctx, s) }()
			if err := gate.Arrived(ctx, "the write is admitted"); err != nil {
				t.Fatal(err)
			}
			s.FenceLocalWrites()
			gate.Release()
			err, rerr := waits.Recv(ctx, "the write ends", ended)
			if rerr != nil || !errors.Is(err, ErrLocalWritesFenced) || s.NextLSN() != next {
				t.Fatalf("the write ended with %v (%v), next LSN %d; want %v and %d", err, rerr, s.NextLSN(), ErrLocalWritesFenced, next)
			}
		})
	}
	t.Run("full log", func(t *testing.T) {
		ctx, cancel := waits.Deadline(t, t.Context(), 20*time.Second)
		defer cancel()
		s := admissionPressureV3(t, 15) // and nothing flushes it
		if s.admission.PressureState() != "hard" {
			t.Fatalf("fixture: pressure %s, want hard", s.admission.PressureState())
		}
		waiting := waits.NewGate(t)
		sleep := s.admission.sleepFn
		s.admission.sleepFn = func(d time.Duration) { waiting.Arrive(); sleep(d) }
		// With a hold, the write waits for room as long as its command may.
		held, done := WithWALWriteHold(ctx, s, time.Now(), 15*time.Second, false)
		defer done()
		ended := make(chan error, 1)
		go func() { _, err := s.WriteContext(held, 1, blk('x')); ended <- err }()
		if err := waiting.Arrived(ctx, "the write waits for room"); err != nil {
			t.Fatal(err)
		}
		s.FenceLocalWrites()
		waiting.Release()
		if err, rerr := waits.Recv(ctx, "the write ends", ended); rerr != nil || !errors.Is(err, ErrLocalWritesFenced) {
			t.Fatalf("the write ended with %v (%v); want %v", err, rerr, ErrLocalWritesFenced)
		}
	})
}

// A write that waited all the time that another replica was the primary writes
// nothing when this store numbers entries again: its guest may have written the
// block to the other primary since. So does the first write of a command that
// arrived before the fence. The next one is admitted.
func TestACommandFromBeforeTheFenceWritesNothingAfterIt(t *testing.T) {
	for _, tc := range localWrites {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := waits.Deadline(t, t.Context(), 20*time.Second)
			defer cancel()
			s := admissionPressureV3(t, 2)
			s.admission = nil // the fast path would hold s.mu at the gate
			gate := waits.NewGate(t)
			s.testAfterAdmit = gate.Arrive
			next := s.NextLSN()
			ended := make(chan error, 1)
			go func() { ended <- tc.write(ctx, s) }()
			if err := gate.Arrived(ctx, "the write is admitted"); err != nil {
				t.Fatal(err)
			}
			command := WithWALWriteArrival(ctx, s, time.Time{})
			s.FenceLocalWrites()
			s.AdmitLocalWrites()
			gate.Release()
			if err, rerr := waits.Recv(ctx, "the write ends", ended); rerr != nil || !errors.Is(err, ErrLocalWritesFenced) || s.NextLSN() != next {
				t.Fatalf("the write ended with %v (%v), next LSN %d; want %v and %d", err, rerr, s.NextLSN(), ErrLocalWritesFenced, next)
			}
			s.testAfterAdmit = nil
			if err := tc.write(command, s); !errors.Is(err, ErrLocalWritesFenced) || s.NextLSN() != next {
				t.Fatalf("the first write of a command from before the fence: %v, next LSN %d; want %v and %d", err, s.NextLSN(), ErrLocalWritesFenced, next)
			}
			if err := tc.write(ctx, s); err != nil {
				t.Fatalf("the next write: %v", err)
			}
		})
	}
}

// The host may say the same more than once.
func TestTheFenceIsSetAndEndedOnce(t *testing.T) {
	s := admissionPressureV3(t, 2)
	for _, step := range []struct {
		name   string
		do     func()
		fenced bool
	}{
		{"admitted, never fenced", s.AdmitLocalWrites, false},
		{"fenced", s.FenceLocalWrites, true},
		{"fenced again", s.FenceLocalWrites, true},
		{"admitted", s.AdmitLocalWrites, false},
		{"admitted again", s.AdmitLocalWrites, false},
	} {
		step.do()
		if _, err := s.Write(1, blk('x')); errors.Is(err, ErrLocalWritesFenced) != step.fenced || err != nil && !step.fenced {
			t.Fatalf("%s: a write ended with %v; want it fenced: %t", step.name, err, step.fenced)
		}
	}
}

// The fence returns after an append that it can no longer stop, never beside
// it: what the store does next (a role call, another replica's entry) finds
// that append's LSN taken.
func TestTheFenceWaitsForAnAppendInProgress(t *testing.T) {
	ctx, cancel := waits.Deadline(t, t.Context(), 20*time.Second)
	defer cancel()
	s := admissionPressureV3(t, 2)
	next := s.NextLSN()
	gate := waits.NewGate(t)
	writeAt := s.v3.w.writeAt
	s.v3.w.writeAt = func(p []byte, off int64) (int, error) { gate.Arrive(); return writeAt(p, off) }
	wrote := make(chan error, 1)
	go func() { _, err := s.WriteContext(ctx, 1, blk('x')); wrote <- err }()
	if err := gate.Arrived(ctx, "the append reaches the file"); err != nil {
		t.Fatal(err)
	}
	var fenced waits.Event
	go func() { s.FenceLocalWrites(); fenced.Mark() }()
	if err := waits.Absent(ctx, "the fence returns beside the append", 100*time.Millisecond, func() bool { return !fenced.At().IsZero() }); err != nil {
		t.Fatal(err)
	}
	gate.Release()
	if err := fenced.Wait(ctx, "the fence returns"); err != nil {
		t.Fatal(err)
	}
	if err, rerr := waits.Recv(ctx, "the write ends", wrote); rerr != nil || err != nil {
		t.Fatalf("the append in progress ended with %v (%v)", err, rerr)
	}
	if got := s.NextLSN(); got != next+1 {
		t.Fatalf("next LSN %d; want %d", got, next+1)
	}
}
