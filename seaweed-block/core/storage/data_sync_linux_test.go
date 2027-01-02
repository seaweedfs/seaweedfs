//go:build linux

package storage

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"golang.org/x/sys/unix"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestPrezeroCreatesInitializedVolume(t *testing.T) {
	t.Setenv("SWBLOCK_ALLOCATION", "")
	t.Setenv("SWBLOCK_SYNC", "fdatasync")
	t.Setenv("SWBLOCK_PREZERO", "1")
	path := filepath.Join(t.TempDir(), "volume")
	s, e := CreateWALStore(path, 32, 4096)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	f, e := os.Open(path)
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	if e = verifyInitializedFile(f, 0, fileSize(t, f.Name())); e != nil {
		t.Fatalf("prezero must eliminate holes and unwritten extents: %v", e)
	}
	if _, e = s.Recover(); e != nil {
		t.Fatal(e)
	}
	b, e := s.Read(31)
	if e != nil || !bytes.Equal(b, make([]byte, 4096)) {
		t.Fatalf("new extent bytes: %v", e)
	}
}

// A grow initializes what it adds, and writes nothing over what was there.
func TestPrezeroInitializesWhatAGrowAdds(t *testing.T) {
	t.Setenv("SWBLOCK_ALLOCATION", "")
	t.Setenv("SWBLOCK_PREZERO", "1")
	s, path := newStoreToGrow(t)
	mustWriteSynced(t, s, growFrom-1, 0xa9)
	mustFlush(t, s)
	mustGrow(t, s, growTo)
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := verifyInitializedFile(f, 0, fileSize(t, f.Name())); err != nil {
		t.Fatalf("the longer file has holes or unwritten extents: %v", err)
	}
	mustHold(t, s, map[uint32]byte{growFrom - 1: 0xa9})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// A store that was created without prezero grows with it: only what the grow
// adds must be initialized.
func TestPrezeroGrowsAStoreThatWasCreatedSparse(t *testing.T) {
	t.Setenv("SWBLOCK_ALLOCATION", "")
	t.Setenv("SWBLOCK_PREZERO", "")
	s, _ := newStoreToGrow(t)
	if verifyInitializedFile(s.fd, 0, fileSize(t, s.fd.Name())) == nil {
		t.Fatal("the store has no hole to begin with")
	}
	t.Setenv("SWBLOCK_PREZERO", "1")
	old := int64(s.extentBase) + growFrom*v3TestBlock
	mustGrow(t, s, growTo)
	if err := verifyInitializedFile(s.fd, old, fileSize(t, s.fd.Name())); err != nil {
		t.Fatalf("what the grow added: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// The kernel reports a write that it lost to one fsync of the file, whoever
// calls it. When that is the one of a grow, no guest write is acknowledged any
// more: the next fsync would succeed without the data.
func TestAFailedSyncOfAGrowStopsTheStore(t *testing.T) {
	t.Setenv("SWBLOCK_ALLOCATION", "")
	t.Setenv("SWBLOCK_PREZERO", "")
	s, _ := newStoreToGrow(t)
	defer crashRecoveryHardeningStore(t, s)
	if _, err := s.Write(1, blk(0xa1)); err != nil { // not synced yet
		t.Fatal(err)
	}
	t.Setenv("SWBLOCK_PREZERO", "1")
	saved := prezeroSync
	t.Cleanup(func() { prezeroSync = saved })
	prezeroSync = func(*os.File) error { return unix.EIO }
	if err := s.Grow(growTo); !errors.Is(err, unix.EIO) {
		t.Fatalf("grow: %v, want the failed sync", err)
	}
	prezeroSync = saved
	if _, err := s.Sync(); !errors.Is(err, ErrFsyncFailed) {
		t.Fatalf("a guest's sync after the failed one of the grow: %v, want ErrFsyncFailed", err)
	}
	if err := s.Grow(growTo); !errors.Is(err, ErrFsyncFailed) || s.NumBlocks() != growFrom {
		t.Fatalf("grow again: %v, with %d blocks; want ErrFsyncFailed and %d", err, s.NumBlocks(), growFrom)
	}
}

// A grow that failed can leave the file longer than the next one wants it. What
// is above that one's size stays a hole, and does not stop it. Each slice that
// is synced is reported, as the start of a volume has to show progress.
func TestPrezeroGrowsLessThanAFailedGrowWanted(t *testing.T) {
	t.Setenv("SWBLOCK_ALLOCATION", "")
	t.Setenv("SWBLOCK_PREZERO", "1")
	s, _ := newStoreToGrow(t)
	if err := s.fd.Truncate(int64(s.extentBase) + 2*growTo*v3TestBlock); err != nil {
		t.Fatal(err)
	}
	var reported []uint64
	s.onProgress = func(phase RecoveryPhase, done uint64) {
		if phase != RecoveryGrow {
			t.Errorf("phase %d, want %d", phase, RecoveryGrow)
		}
		reported = append(reported, done)
	}
	mustGrow(t, s, growTo)
	if want := uint64(growTo-growFrom) * v3TestBlock; len(reported) < 2 || reported[0] != fenceSliceBytes || reported[len(reported)-1] != want {
		t.Errorf("reported %v, want each slice of %d bytes, up to %d", reported, fenceSliceBytes, want)
	}
	if err := verifyInitializedFile(s.fd, int64(s.extentBase), fileSize(t, s.fd.Name())); err == nil {
		t.Error("the file has no hole above the size of the grow")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestInitializedFileRejectsSparseAndUnwritten(t *testing.T) {
	f, e := os.CreateTemp(t.TempDir(), "volume")
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	if e = f.Truncate(1 << 20); e != nil {
		t.Fatal(e)
	}
	if e = verifyInitializedFile(f, 0, fileSize(t, f.Name())); e == nil {
		t.Fatal("sparse file accepted")
	}
	if e = unix.Fallocate(int(f.Fd()), 0, 0, 1<<20); e != nil {
		t.Fatal(e)
	}
	if e = verifyInitializedFile(f, 0, fileSize(t, f.Name())); e == nil {
		t.Fatal("unwritten extents accepted")
	}
}

func TestFdatasyncAcknowledgedWritesSurviveSIGKILL(t *testing.T) {
	if path := os.Getenv("SWBLOCK_TEST_SYNC_CRASH"); path != "" {
		if os.Getenv("SWBLOCK_TEST_SYNC_CHILD_FAILURE") == "1" {
			_ = os.Stdout.Close()
			time.Sleep(30 * time.Millisecond)
			fmt.Fprintln(os.Stderr, "SYNC_CHILD_FAILURE_SETTLED")
			os.Exit(7)
		}
		opts := WALStoreOptions{}
		if os.Getenv("SWBLOCK_TEST_STRICT") == "1" {
			opts.WMode = WModeStrict
		}
		s, e := CreateWALStoreWithOptions(path, 32, 4096, opts)
		if e != nil {
			panic(e)
		}
		if os.Getenv("SWBLOCK_PREZERO") == "0" && verifyInitializedFile(s.fd, 0, fileSize(t, s.fd.Name())) == nil {
			panic("sparse crash arm was silently prezeroed")
		}
		s.DisableAutoFlushForRecoveryTest()
		if _, e = s.Recover(); e != nil {
			panic(e)
		}
		for _, lba := range []uint32{0, 13, 31} {
			if _, e = s.Write(lba, bytes.Repeat([]byte{byte(lba + 17)}, 4096)); e != nil {
				panic(e)
			}
		}
		if n, e := s.Sync(); e != nil || n < 3 {
			panic(fmt.Sprintf("Sync=%d %v", n, e))
		}
		if os.Getenv("SWBLOCK_TEST_EXTENT") == "1" {
			if e = s.flusher.flushOnce(); e != nil {
				panic(e)
			}
		}
		fmt.Println("SYNC_ACKNOWLEDGED")
		for {
			time.Sleep(time.Hour)
		}
	}
	for _, strict := range []string{"0", "1"} {
		for _, prezero := range []string{"0", "1"} {
			for _, extent := range []string{"0", "1"} {
				t.Run("strict"+strict+"/prezero"+prezero+"/extent"+extent, func(t *testing.T) {
					path := filepath.Join(t.TempDir(), "volume")
					// Only a stuck child meets this bound. The child writes and syncs
					// a new 64 MiB volume, which took more than 20 s on a disk that
					// other work kept busy.
					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
					defer cancel()
					cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFdatasyncAcknowledgedWritesSurviveSIGKILL$")
					cmd.Env = append(os.Environ(), "SWBLOCK_ALLOCATION=", "SWBLOCK_SYNC=fdatasync", "SWBLOCK_PREZERO="+prezero, "SWBLOCK_TEST_SYNC_CRASH="+path, "SWBLOCK_TEST_EXTENT="+extent, "SWBLOCK_TEST_STRICT="+strict)
					out, e := cmd.StdoutPipe()
					if e != nil {
						t.Fatal(e)
					}
					var stderr bytes.Buffer
					cmd.Stderr = &stderr
					if e = cmd.Start(); e != nil {
						t.Fatal(e)
					}
					var waitOnce sync.Once
					var waitErr error
					wait := func() { waitOnce.Do(func() { waitErr = cmd.Wait() }) }
					defer func() { _ = cmd.Process.Kill(); wait() }()
					scan := bufio.NewScanner(out)
					ready := false
					for scan.Scan() {
						if scan.Text() == "SYNC_ACKNOWLEDGED" {
							ready = true
							break
						}
					}
					if !ready {
						wait()
						t.Fatalf("no sync ACK: scan=%v wait=%v %s", scan.Err(), waitErr, stderr.String())
					}
					if e = cmd.Process.Kill(); e != nil {
						t.Fatal(e)
					}
					wait()
					exit, ok := waitErr.(*exec.ExitError)
					if !ok {
						t.Fatalf("not killed: %v", waitErr)
					}
					status, ok := exit.Sys().(syscall.WaitStatus)
					if !ok || status.Signal() != syscall.SIGKILL {
						t.Fatalf("wrong exit: %v", waitErr)
					}
					t.Setenv("SWBLOCK_ALLOCATION", "")
					t.Setenv("SWBLOCK_SYNC", "fdatasync")
					t.Setenv("SWBLOCK_PREZERO", prezero)
					s, e := OpenWALStore(path)
					if e != nil {
						t.Fatal(e)
					}
					defer s.Close()
					if _, e = s.Recover(); e != nil {
						t.Fatal(e)
					}
					for _, lba := range []uint32{0, 13, 31} {
						b, e := s.Read(lba)
						if e != nil || !bytes.Equal(b, bytes.Repeat([]byte{byte(lba + 17)}, 4096)) {
							t.Fatalf("acknowledged block%d differs: %v", lba, e)
						}
					}
				})
			}
		}

	}
}

// Run under strace with the sync environment unset/set to verify the
// syscall boundary independently of the selected function's Go identity.
func TestDataSyncSyscallProbe(t *testing.T) {
	opts := WALStoreOptions{}
	if os.Getenv("SWBLOCK_TEST_STRICT") == "1" {
		opts.WMode = WModeStrict
	}
	s, e := CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "volume"), 32, 4096, opts)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	s.DisableAutoFlushForRecoveryTest()
	if _, e = s.Recover(); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Write(7, bytes.Repeat([]byte{0x6d}, 4096)); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Sync(); e != nil {
		t.Fatal(e)
	}
	if e = s.flusher.flushOnce(); e != nil {
		t.Fatal(e)
	}
	b, e := s.Read(7)
	if e != nil || !bytes.Equal(b, bytes.Repeat([]byte{0x6d}, 4096)) {
		t.Fatalf("readback: %v", e)
	}
}

func TestFallocateAllocationIsRefused(t *testing.T) {
	t.Setenv("SWBLOCK_PREZERO", "0")
	t.Setenv("SWBLOCK_ALLOCATION", "fallocate")
	s, err := CreateWALStore(filepath.Join(t.TempDir(), "volume"), 32, 4096)
	if err == nil {
		s.Close()
		t.Fatal("fallocate allocation must be refused")
	}
}

func TestDefaultCreatedVolumeStaysSparse(t *testing.T) {
	t.Setenv("SWBLOCK_SYNC", "")
	t.Setenv("SWBLOCK_PREZERO", "")
	t.Setenv("SWBLOCK_ALLOCATION", "")
	path := filepath.Join(t.TempDir(), "volume")
	s, err := CreateWALStore(path, 262144, 4096)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	stat := info.Sys().(*syscall.Stat_t)
	if allocated := stat.Blocks * 512; allocated >= info.Size()/4 {
		t.Fatalf("default volume lost sparse allocation: allocated=%d size=%d", allocated, info.Size())
	}
}

func TestInvalidCreatePolicyLeavesNoFileAndAllowsRetry(t *testing.T) {
	for _, tc := range []struct{ name, sync, allocation, prezero string }{
		{"sync-before-prezero", "bad", "prezero", "1"},
		{"allocation", "fdatasync", "bad", "0"},
		{"fallocate", "fdatasync", "fallocate", "0"},
		{"prezero", "fdatasync", "", "bad"},
		{"conflict", "fdatasync", "sparse", "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("SWBLOCK_SYNC", tc.sync)
			t.Setenv("SWBLOCK_ALLOCATION", tc.allocation)
			t.Setenv("SWBLOCK_PREZERO", tc.prezero)
			path := filepath.Join(t.TempDir(), "volume")
			s, err := CreateWALStore(path, 32, 4096)
			if err == nil {
				s.Close()
				t.Fatal("invalid policy accepted")
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("invalid policy touched volume before refusal: %v", err)
			}
			t.Setenv("SWBLOCK_SYNC", "fdatasync")
			t.Setenv("SWBLOCK_ALLOCATION", "sparse")
			t.Setenv("SWBLOCK_PREZERO", "0")
			s, err = CreateWALStore(path, 32, 4096)
			if err != nil {
				t.Fatalf("corrected retry failed: %v", err)
			}
			s.Close()
		})
	}
}

func TestSyncCrashFailureDiagnosticsWaitForStderr(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFdatasyncAcknowledgedWritesSurviveSIGKILL$")
	cmd.Env = append(os.Environ(), "SWBLOCK_TEST_SYNC_CRASH=", "SWBLOCK_TEST_SYNC_CHILD_FAILURE=1", "SWBLOCK_ALLOCATION=", "SWBLOCK_PREZERO=0")
	out, err := cmd.CombinedOutput()
	if err == nil || ctx.Err() != nil {
		t.Fatalf("wrong failed-child outcome: %v %v", err, ctx.Err())
	}
	if !strings.Contains(string(out), "SYNC_CHILD_FAILURE_SETTLED") || strings.Contains(string(out), "WARNING: DATA RACE") {
		t.Fatalf("failure diagnostics read before child settlement: %s", out)
	}
}

func TestSyncControlsIgnoreAmbientAllocation(t *testing.T) {
	for _, tc := range []struct{ name, test, allocation string }{
		{"prezero", "TestPrezeroCreatesInitializedVolume", "sparse"},
		{"crash-matrix", "TestFdatasyncAcknowledgedWritesSurviveSIGKILL", "prezero"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The crash-matrix child is fdatasync-bound and takes 1-35 s on a
			// slow disk, so it runs until the parent test's deadline rather
			// than a fixed budget.
			var ctx context.Context
			var cancel context.CancelFunc
			if d, ok := t.Deadline(); ok {
				ctx, cancel = context.WithDeadline(context.Background(), d.Add(-10*time.Second))
			} else {
				ctx, cancel = context.WithCancel(context.Background())
			}
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+tc.test+"$")
			cmd.Env = append(os.Environ(), "SWBLOCK_TEST_SYNC_CRASH=", "SWBLOCK_TEST_SYNC_CHILD_FAILURE=", "SWBLOCK_ALLOCATION="+tc.allocation, "SWBLOCK_PREZERO=0")
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("ambient allocation contaminated control: %v: %s", err, out)
			}
		})
	}
}
