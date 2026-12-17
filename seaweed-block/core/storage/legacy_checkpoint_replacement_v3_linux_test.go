//go:build linux

package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestNativeReplacementCheckpointSIGKILL(t *testing.T) {
	const phaseEnv, pathEnv = "SW_BLOCK_NATIVE_CHECKPOINT_KILL", "SW_BLOCK_NATIVE_CHECKPOINT_PATH"
	const skipHookEnv = "SW_BLOCK_NATIVE_CHECKPOINT_SKIP_HOOK"
	if phase := os.Getenv(phaseEnv); phase != "" {
		s, err := createMappedWALStoreV3ForTest(os.Getenv(pathEnv), 16, 4096, 64*1024, WModeStrict, 4)
		if err != nil {
			t.Fatal(err)
		}
		s.DisableAutoFlushForRecoveryTest()
		if _, err := s.Write(3, blk(0x7C)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		kill := func() error { return syscall.Kill(os.Getpid(), syscall.SIGKILL) }
		switch phase {
		case "extent_sync":
			s.flusher.afterExtentSyncForTest = func() { _ = kill() }
		case "slot_pwrite":
			if os.Getenv(skipHookEnv) != phase {
				s.v3.pub.io.fsync = kill
			}
		case "slot_sync":
			// The named destination-slot sync boundary of the bracketed
			// publication (after the real fsync), not an fsync ordinal.
			if os.Getenv(skipHookEnv) != phase {
				s.v3.pub.testSlotSyncErr = func(slotIDV3) error { return kill() }
			}
		case "slot_retired":
			// After the intent's retirement is durable, before the ack.
			s.v3.pub.testAfterRetireErr = func(slotIDV3) error { return kill() }
		case "tail_publication":
		default:
			t.Fatal("unknown native checkpoint crash phase", phase)
		}
		if err := s.flusher.flushOnce(); err != nil {
			t.Fatal(err)
		}
		if phase == "tail_publication" {
			_ = kill()
			t.Fatal("SIGKILL returned")
		}
		t.Fatal("flush returned without reaching crash hook", phase)
	}
	for _, phase := range []string{"extent_sync", "slot_pwrite", "slot_sync", "slot_retired", "tail_publication"} {
		t.Run(phase, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "volume")
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestNativeReplacementCheckpointSIGKILL$")
			cmd.Env = append(os.Environ(), phaseEnv+"="+phase, pathEnv+"="+path)
			out, err := cmd.CombinedOutput()
			var exited *exec.ExitError
			if ctx.Err() != nil || !errors.As(err, &exited) || exited.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("helper did not reach its own crash hook: %v ctx=%v output=%s", err, ctx.Err(), out)
			}
			r, err := OpenWALStore(path)
			if err != nil {
				t.Fatal(err)
			}
			r.DisableAutoFlushForRecoveryTest()
			t.Cleanup(func() { _ = r.Close() })
			// (D): a kill at slot_sync leaves this boot's intent pending, so the
			// same-boot reopen EXCLUDES the durable but never-retired
			// destination and selects the other slot (checkpoint 0). Once the
			// intent is durably retired (slot_retired, tail_publication) the
			// destination is selected (checkpoint 1).
			cp := r.CheckpointLSN()
			want := map[string]uint64{"extent_sync": 0, "slot_sync": 0, "slot_retired": 1, "tail_publication": 1}
			if w, ok := want[phase]; cp > 1 || (ok && cp != w) {
				t.Fatalf("%s checkpoint=%d", phase, cp)
			}
			if _, err := r.Recover(); err != nil {
				t.Fatal(err)
			}
			if got, err := r.Read(3); err != nil || !bytes.Equal(got, blk(0x7C)) {
				t.Fatalf("acknowledged bytes lost at %s: %v", phase, err)
			}
			if r.NextLSN() != 2 {
				t.Fatalf("recovered allocator=%d", r.NextLSN())
			}
		})
	}
	for _, phase := range []string{"slot_pwrite", "slot_sync"} {
		t.Run("missing_hook_"+phase, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "volume")
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestNativeReplacementCheckpointSIGKILL$")
			cmd.Env = append(os.Environ(), phaseEnv+"="+phase, pathEnv+"="+path, skipHookEnv+"="+phase)
			out, err := cmd.CombinedOutput()
			var exited *exec.ExitError
			if ctx.Err() != nil || !errors.As(err, &exited) || exited.ProcessState.Sys().(syscall.WaitStatus).Signaled() || !bytes.Contains(out, []byte("flush returned without reaching crash hook")) {
				t.Fatalf("missing %s hook was not detected: %v ctx=%v output=%s", phase, err, ctx.Err(), out)
			}
		})
	}
}
