package storage

import (
	"context"
	"reflect"
	"testing"
	"time"
)

func TestRecoveryMapCountsOneTiBEntriesWithoutATotalDeadline(t *testing.T) {
	src := make([]chunkLSNEntryV3, 262144)
	var high uint64
	ctx := WithRecoveryProgress(context.Background(), func(phase RecoveryPhase, done uint64) {
		if phase != RecoveryMap || done <= high || done > 262144 {
			t.Fatalf("progress %d/%d", phase, done)
		}
		high = done
	})
	got, err := copyRecoveryMap(ctx, nil, src)
	if err != nil || high != 262144 || !reflect.DeepEqual(got, src) {
		t.Fatalf("copied %d observed %d: %v", len(got), high, err)
	}
}

func TestWALStoreRecoveryReportsRealCompletedWork(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	writeSynced(t, s, 1, 1)
	seen := map[RecoveryPhase]uint64{}
	ctx := WithRecoveryProgress(context.Background(), func(phase RecoveryPhase, done uint64) {
		if done <= seen[phase] {
			t.Fatalf("non-monotone %d/%d", phase, done)
		}
		seen[phase] = done
	})
	if frontier, err := s.RecoverContext(ctx); err != nil || frontier != 1 {
		t.Fatalf("recover=%d %v", frontier, err)
	}
	for _, phase := range []RecoveryPhase{RecoveryScan, RecoveryMap, RecoveryReplay} {
		if seen[phase] == 0 {
			t.Fatalf("real recovery omitted phase %d: %v", phase, seen)
		}
	}
}

func TestWALStoreOpenReportsValidatedMapAndCopyBeforeReplay(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	writeSynced(t, s, 1, 1)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	seen := map[RecoveryPhase]uint64{}
	phase := RecoveryPhase(0)
	r, err := OpenWALStoreWithOptions(path, WALStoreOptions{RecoveryProgress: func(p RecoveryPhase, done uint64) {
		if p < phase || done <= seen[p] {
			t.Fatalf("backwards open progress %d/%d", p, done)
		}
		phase, seen[p] = p, done
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if seen[RecoveryOpenMap] == 0 || seen[RecoveryOpenCopy] != 16 {
		t.Fatalf("unobserved open work: %v", seen)
	}
}

func TestRecoveryReporterSlowReplayReportsBeforeTheEntryBatch(t *testing.T) {
	now := time.Unix(1000, 0)
	last := now
	var high uint64
	ctx := WithRecoveryProgress(context.Background(), func(phase RecoveryPhase, done uint64) {
		if phase != RecoveryReplay || done <= high || now.Sub(last) > time.Second {
			t.Fatalf("steady replay stalled between reports: phase=%d done=%d gap=%s", phase, done, now.Sub(last))
		}
		high, last = done, now
	})
	r := newRecoveryReporter(ctx, RecoveryReplay)
	r.now = func() time.Time { return now }
	// A 256-entry batch needs 128 seconds, far longer than the watchdog.
	for i := 0; i < 256; i++ {
		now = now.Add(500 * time.Millisecond)
		r.advance(1)
	}
	r.finish()
	if high != 256 {
		t.Fatalf("completed entries=%d", high)
	}
}
