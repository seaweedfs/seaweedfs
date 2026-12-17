//go:build linux

package csi

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The CSI node plugin stages a filesystem volume by mounting it, so the check
// belongs to staging: an existing ext2/3/4 filesystem is checked (preen)
// before it is mounted, and a check that leaves errors uncorrected (exit
// status 4 or more) refuses the mount. An existing filesystem is never
// formatted.
func TestStagingChecksAnExistingFilesystemBeforeMount(t *testing.T) {
	for _, tc := range []struct {
		name      string
		fsckExit  string
		wantMount bool
	}{
		{"clean", "0", true},
		{"errors corrected", "1", true},
		{"errors left uncorrected", "4", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bin, logf := t.TempDir(), filepath.Join(t.TempDir(), "calls")
			script := func(name, body string) {
				if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			script("blkid", `echo '/dev/x: TYPE="ext4"'`)
			// The calls log reaches the stubs through the environment and is
			// quoted, so a temp path with spaces still works.
			t.Setenv("CALLS_LOG", logf)
			script("fsck.ext4", `echo "fsck.ext4 $*" >> "$CALLS_LOG"; exit `+tc.fsckExit)
			script("mount", `echo "mount $*" >> "$CALLS_LOG"`)
			script("mkfs.ext4", `echo "mkfs.ext4 $*" >> "$CALLS_LOG"`)
			t.Setenv("PATH", bin+":"+os.Getenv("PATH"))

			err := (&realMountUtil{}).FormatAndMount(context.Background(), "/dev/x", t.TempDir(), "ext4")
			raw, _ := os.ReadFile(logf)
			calls := strings.Split(strings.TrimSpace(string(raw)), "\n")
			if len(calls) == 0 || !strings.HasPrefix(calls[0], "fsck.ext4 ") || !strings.Contains(calls[0], "-p") {
				t.Fatalf("calls %q: the first must be a preen check (fsck.ext4 -p) of the existing filesystem", calls)
			}
			mounted := strings.Contains(string(raw), "mount ")
			if mounted != tc.wantMount || (err == nil) != tc.wantMount {
				t.Fatalf("fsck exit %s: mounted=%v err=%v; want mounted=%v", tc.fsckExit, mounted, err, tc.wantMount)
			}
			if strings.Contains(string(raw), "mkfs.ext4") {
				t.Fatal("an existing filesystem was formatted")
			}
		})
	}
}
