package storage

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestRecoveryCancellationKeepsLiveGeometryAndCanRetry(t *testing.T) {
	s, err := createMappedWALStoreV3ForTest(filepath.Join(t.TempDir(), "volume"), 2048, 4096, v3TestWAL, WModeStrict, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	writeSynced(t, s, 1500, 1500)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = WithRecoveryProgress(ctx, func(phase RecoveryPhase, done uint64) {
		if phase == RecoveryMap && done == 256 {
			cancel()
		}
	})
	if _, err := s.RecoverContext(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	if s.v3.mapEntries.len() != 2048 {
		t.Fatalf("interrupted recovery published %d entries, want 2048", s.v3.mapEntries.len())
	}
	got, err := s.Read(1500)
	if err != nil || !bytes.Equal(got, blk(byte(1500%256))) {
		t.Fatalf("canceled recovery lost live data: %v", err)
	}
	writeSynced(t, s, 1800, 1800)
	if _, err := s.Recover(); err != nil {
		t.Fatalf("retry: %v", err)
	}
	for _, lba := range []uint32{1500, 1800} {
		got, err := s.Read(lba)
		if err != nil || !bytes.Equal(got, blk(byte(lba))) {
			t.Fatalf("retry LBA %d: %v", lba, err)
		}
	}
}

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
	// Open validates the selected and fallback roots, then binding validates
	// both again. All four reads belong to one cumulative open-map frontier.
	if seen[RecoveryOpenMap] != 64 || seen[RecoveryOpenCopy] != 16 {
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

func TestRecoveryProgressRealLoopsOutliveAWindow(t *testing.T) {
	s, err := createMappedWALStoreV3ForTest(filepath.Join(t.TempDir(), "volume"), 2048, 4096, 4<<20, WModeStrict, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for lba := uint32(0); lba < 512; lba++ {
		if _, err := s.Write(lba, blk(byte(lba))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	times := map[RecoveryPhase]time.Time{}
	last := map[RecoveryPhase]time.Time{}
	seen := map[RecoveryPhase]uint64{}
	phase := RecoveryPhase(0)
	base := time.Unix(1000, 0)
	ctx := context.WithValue(context.Background(), recoveryClockKey{}, func(p RecoveryPhase) time.Time {
		now := times[p]
		if now.IsZero() {
			now = base
		}
		now = now.Add(500 * time.Millisecond)
		times[p] = now
		return now
	})
	ctx = WithRecoveryProgress(ctx, func(p RecoveryPhase, done uint64) {
		if p < phase || done <= seen[p] {
			t.Fatalf("non-monotone actual work %d/%d after %d", p, done, phase)
		}
		if previous := last[p]; !previous.IsZero() && times[p].Sub(previous) > time.Second {
			t.Fatalf("actual phase %d exceeded inactivity window between reports: %s", p, times[p].Sub(previous))
		}
		phase, seen[p], last[p] = p, done, times[p]
	})
	if _, err := s.RecoverContext(ctx); err != nil {
		t.Fatal(err)
	}
	for _, p := range []RecoveryPhase{RecoveryScan, RecoveryScanSpans, RecoveryScanSort, RecoveryScanFrontier, RecoveryProject, RecoveryDecide, RecoveryMap, RecoveryReplay, RecoveryReclaim} {
		if seen[p] == 0 {
			t.Errorf("unobserved actual phase %d", p)
		}
		if p != RecoveryScanSort && times[p].Sub(base) <= 2*time.Second {
			t.Errorf("control phase %d did not span multiple windows", p)
		}
	}
}

func TestRecoveryProgressBindingReadsOutliveAWindow(t *testing.T) {
	s, err := createMappedWALStoreV3ForTest(filepath.Join(t.TempDir(), "volume"), 2048, 4096, v3TestWAL, WModeStrict, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	now := time.Unix(1000, 0)
	start, last := now, now
	var seen uint64
	ctx := WithRecoveryProgress(context.Background(), func(p RecoveryPhase, done uint64) {
		if p != RecoveryOpenMap || done <= seen || now.Sub(last) > time.Second {
			t.Fatalf("binding progress %d/%d gap %s", p, done, now.Sub(last))
		}
		seen, last = done, now
	})
	r := newRecoveryReporter(ctx, RecoveryOpenMap)
	r.now = func() time.Time { now = now.Add(500 * time.Millisecond); return now }
	if err := s.v3.pub.bindMapV3Progress(s.v3.pub.mapCurrent, s.v3.mapProof, r); err != nil {
		t.Fatal(err)
	}
	r.finish()
	if seen != 4096 || now.Sub(start) <= 2*time.Second {
		t.Fatalf("binding omitted pages: done=%d elapsed=%s", seen, now.Sub(start))
	}
}

func TestRecoveryProgressInstallingLoopsOutliveAWindow(t *testing.T) {
	for _, reopen := range []bool{false, true} {
		t.Run(map[bool]string{false: "live_install_replay", true: "reopen_retention"}[reopen], func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "volume")
			s, err := createMappedWALStoreV3ForTest(path, 2048, 4096, 4<<20, WModeStrict, 1)
			if err != nil {
				t.Fatal(err)
			}
			h := beginV3(t, s, 0, idA)
			for lba := uint32(0); lba < 512; lba++ {
				if err := h.ApplyInstallEntry(lba, blk(byte(lba)), uint64(lba)+1); err != nil {
					t.Fatal(err)
				}
			}
			if reopen {
				crashRecoveryHardeningStore(t, s)
				s, err = OpenWALStore(path)
				if err != nil {
					t.Fatal(err)
				}
			}
			defer s.Close()
			now := time.Unix(1000, 0)
			start, last := now, now
			var seen uint64
			ctx := context.WithValue(context.Background(), recoveryClockKey{}, func(p RecoveryPhase) time.Time {
				if p == RecoveryInstall {
					now = now.Add(500 * time.Millisecond)
				}
				return now
			})
			ctx = WithRecoveryProgress(ctx, func(p RecoveryPhase, done uint64) {
				if p != RecoveryInstall {
					return
				}
				if done <= seen || now.Sub(last) > time.Second {
					t.Fatalf("install progress=%d gap=%s", done, now.Sub(last))
				}
				seen, last = done, now
			})
			if _, err := s.RecoverContext(ctx); !errors.Is(err, ErrBaseIncomplete) {
				t.Fatalf("install outcome: %v", err)
			}
			if seen != 512 || now.Sub(start) <= 2*time.Second {
				t.Fatalf("install work=%d elapsed=%s", seen, now.Sub(start))
			}
		})
	}
}
