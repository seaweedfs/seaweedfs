//go:build linux

package csi

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// stagingStubs puts ONLY the given stub commands on PATH (no system PATH),
// so an unexpected command fails instead of running for real. Each stub logs
// its argv to the calls file through CALLS_LOG.
func stagingStubs(t *testing.T, stubs map[string]string) (logf string) {
	t.Helper()
	bin := t.TempDir()
	logf = filepath.Join(t.TempDir(), "calls")
	for name, body := range stubs {
		script := "#!/bin/sh\necho \"" + name + " $*\" >> \"$CALLS_LOG\"\n" + body + "\n"
		if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("CALLS_LOG", logf)
	t.Setenv("PATH", bin)
	return logf
}

func stagingCalls(t *testing.T, logf string) []string {
	t.Helper()
	raw, err := os.ReadFile(logf)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(string(raw)), "\n")
}

func called(calls []string, cmd string) bool {
	for _, c := range calls {
		if c == cmd || strings.HasPrefix(c, cmd+" ") {
			return true
		}
	}
	return false
}

// withDeviceMounts replaces the mount-point lookup FormatAndMount uses before
// a repair (production: realMountUtil.DeviceMountPoints).
func withDeviceMounts(t *testing.T, points []string, err error) {
	t.Helper()
	old := deviceMountPointsForCheck
	deviceMountPointsForCheck = func(context.Context, *realMountUtil, string) ([]string, error) { return points, err }
	t.Cleanup(func() { deviceMountPointsForCheck = old })
}

const blkidExt4 = `echo DEVNAME=/dev/x; echo TYPE=ext4`

// The CSI node plugin stages a filesystem volume by mounting it, so the check
// belongs to staging. An existing ext2/3/4 filesystem that is mounted nowhere
// is preened (fsck.<type> -p <device>) before it is mounted. Only exit 0
// (clean) and 1 (errors corrected) mount; 2 (reboot advised), 3, 4 or more,
// or a checker that cannot run refuse the mount. An existing filesystem is
// never formatted.
func TestStagingChecksAnExistingFilesystemBeforeMount(t *testing.T) {
	for _, tc := range []struct {
		name      string
		fsckBody  string // "" = no checker installed
		wantMount bool
	}{
		{"clean", "exit 0", true},
		{"errors corrected", "exit 1", true},
		{"reboot advised", "exit 2", false},
		{"corrected and reboot advised", "exit 3", false},
		{"errors left uncorrected", "exit 4", false},
		{"no checker installed", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stubs := map[string]string{"blkid": blkidExt4, "mount": "exit 0", "mkfs.ext4": "exit 0"}
			if tc.fsckBody != "" {
				stubs["fsck.ext4"] = tc.fsckBody
			}
			logf := stagingStubs(t, stubs)
			withDeviceMounts(t, nil, nil)
			err := (&realMountUtil{}).FormatAndMount(context.Background(), "/dev/x", t.TempDir(), "ext4")
			calls := stagingCalls(t, logf)
			if tc.fsckBody != "" && !called(calls, "fsck.ext4 -p /dev/x") {
				t.Fatalf("calls %q: want exactly 'fsck.ext4 -p /dev/x' before the mount", calls)
			}
			if mounted := called(calls, "mount"); mounted != tc.wantMount || (err == nil) != tc.wantMount {
				t.Fatalf("calls %q err %v: want mounted=%v", calls, err, tc.wantMount)
			}
			if called(calls, "mkfs.ext4") {
				t.Fatal("an existing filesystem was formatted")
			}
		})
	}
}

// A device mounted anywhere (a surviving pod bind, another staging path) is
// never preened: the repair would modify a mounted filesystem. A lookup that
// fails refuses too. Nothing is checked, formatted or mounted.
func TestStagingRefusesToCheckAMountedDevice(t *testing.T) {
	for _, tc := range []struct {
		name   string
		points []string
		err    error
	}{
		{"mounted elsewhere", []string{"/var/lib/kubelet/pods/p/volumes/x/mount"}, nil},
		{"lookup failed", nil, errors.New("injected mountinfo read error")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logf := stagingStubs(t, map[string]string{"blkid": blkidExt4, "fsck.ext4": "exit 0", "mount": "exit 0", "mkfs.ext4": "exit 0"})
			withDeviceMounts(t, tc.points, tc.err)
			err := (&realMountUtil{}).FormatAndMount(context.Background(), "/dev/x", t.TempDir(), "ext4")
			calls := stagingCalls(t, logf)
			if err == nil {
				t.Fatalf("staging a device that is %s succeeded (calls %q)", tc.name, calls)
			}
			for _, c := range []string{"fsck.ext4", "mkfs.ext4", "mount"} {
				if called(calls, c) {
					t.Fatalf("%s ran on a device that is %s: calls %q", c, tc.name, calls)
				}
			}
		})
	}
}

// The filesystem type is DETECTED, exactly: a partition table alone, a
// different filesystem type than requested, or an unrecognised signature is
// refused, never treated as blank (no format) and never preened as the
// requested type. Only a device with no signature at all is formatted.
func TestStagingDetectsTheFilesystemTypeExactly(t *testing.T) {
	for _, tc := range []struct {
		name     string
		blkid    string
		wantMkfs bool
		wantErr  bool
	}{
		{"partition table only", `echo DEVNAME=/dev/x; echo PTTYPE=gpt`, false, true},
		{"other filesystem type", `echo DEVNAME=/dev/x; echo TYPE=xfs`, false, true},
		{"signature without a type", `echo DEVNAME=/dev/x; echo USAGE=raid`, false, true},
		{"blank device", `exit 2`, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logf := stagingStubs(t, map[string]string{"blkid": tc.blkid, "fsck.ext4": "exit 0", "mount": "exit 0", "mkfs.ext4": "exit 0"})
			withDeviceMounts(t, nil, nil)
			err := (&realMountUtil{}).FormatAndMount(context.Background(), "/dev/x", t.TempDir(), "ext4")
			calls := stagingCalls(t, logf)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err %v; want error=%v (calls %q)", err, tc.wantErr, calls)
			}
			if called(calls, "mkfs.ext4") != tc.wantMkfs {
				t.Fatalf("mkfs ran=%v; want %v (calls %q)", called(calls, "mkfs.ext4"), tc.wantMkfs, calls)
			}
			if called(calls, "fsck.ext4") {
				t.Fatalf("fsck.ext4 ran on a device that is not an existing ext4 filesystem: %q", calls)
			}
			if tc.wantErr && called(calls, "mount") {
				t.Fatalf("mounted despite the refusal: %q", calls)
			}
		})
	}
}

// The preen is a repair: once started it runs to its own end, whatever the
// request's deadline (kubelet's stage deadline is 2 min). An ended request
// then does not mount; the next stage checks afresh. The request is ended
// only AFTER the checker has signalled that it started, so the test does not
// depend on how long setup and blkid take.
func TestStagingCheckOutlivesTheRequest(t *testing.T) {
	dir := t.TempDir()
	started, release, done := filepath.Join(dir, "started"), filepath.Join(dir, "release"), filepath.Join(dir, "done")
	t.Setenv("FSCK_STARTED", started)
	t.Setenv("FSCK_RELEASE", release)
	t.Setenv("FSCK_DONE", done)
	// absolute paths: the stub PATH holds only stubs; the wait is bounded (~10 s)
	logf := stagingStubs(t, map[string]string{"blkid": blkidExt4, "mount": "exit 0", "mkfs.ext4": "exit 0",
		"fsck.ext4": `: > "$FSCK_STARTED"; i=0; while [ ! -e "$FSCK_RELEASE" ] && [ $i -lt 200 ]; do /bin/sleep 0.05; i=$((i+1)); done; : > "$FSCK_DONE"; exit 0`})
	withDeviceMounts(t, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- (&realMountUtil{}).FormatAndMount(ctx, "/dev/x", t.TempDir(), "ext4") }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(started); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the checker never started")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel() // the request ends while the checker runs
	if err := os.WriteFile(release, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	err := <-result
	if _, statErr := os.Stat(done); statErr != nil {
		t.Fatalf("the check was killed with the request (no done marker): %v", statErr)
	}
	if err == nil {
		t.Fatal("staging succeeded after its request ended")
	}
	if called(stagingCalls(t, logf), "mount") {
		t.Fatal("mounted after the request ended")
	}
}

// A request that has already ended starts no check and mounts nothing.
func TestStagingStartsNoCheckOnAnEndedRequest(t *testing.T) {
	logf := stagingStubs(t, map[string]string{"blkid": blkidExt4, "fsck.ext4": "exit 0", "mount": "exit 0", "mkfs.ext4": "exit 0"})
	withDeviceMounts(t, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := (&realMountUtil{}).FormatAndMount(ctx, "/dev/x", t.TempDir(), "ext4"); err == nil {
		t.Fatal("staging succeeded on an ended request")
	}
	calls := stagingCalls(t, logf)
	if called(calls, "fsck.ext4") || called(calls, "mount") || called(calls, "mkfs.ext4") {
		t.Fatalf("an ended request ran %q", calls)
	}
}
