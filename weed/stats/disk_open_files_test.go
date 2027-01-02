//go:build linux

package stats

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
)

func TestTooManyOpenFilesSayNothingAboutTheDisk(t *testing.T) {
	config := DefaultDiskIOProbeConfig()
	config.Enabled = true
	config.Timeout, config.SlowLatency = time.Minute, time.Hour // a slow machine is not the matter here
	for _, tc := range []struct {
		name    string
		failing bool // before the open files run out
	}{
		{"healthy disk", false},
		{"failing disk", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.failing {
				if err := os.Symlink("/", filepath.Join(dir, ".disk-health-check")); err != nil {
					t.Skip(err)
				}
			}
			probe := func(when string) {
				for i := 0; i < config.MinSamples; i++ {
					ProbeDiskIO(dir, config)
				}
				disk := &volume_server_pb.DiskStatus{Dir: dir}
				diskProbe(disk, config)
				if failing := strings.Contains(disk.Error, "io: "); failing != tc.failing {
					t.Errorf("%s: failing = %v, want %v (%q)", when, failing, tc.failing, disk.Error)
				}
			}
			probe("with open files left")
			actual, _ := diskRegistry.Load(dir)
			state := actual.(*diskState)
			samples := len(state.samples)

			var limit syscall.Rlimit
			if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
				t.Skip(err)
			}
			if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &syscall.Rlimit{Cur: 0, Max: limit.Max}); err != nil {
				t.Skip(err)
			}
			defer syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit)
			if f, err := os.Open(dir); err == nil {
				f.Close()
				t.Skip("the limit of open files does not hold here")
			}
			probe("with no open file left")
			if got := len(state.samples); got != samples {
				t.Errorf("with no open file left: %d samples, want the %d from before", got, samples)
			}
		})
	}
}
