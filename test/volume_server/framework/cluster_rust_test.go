package framework

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/volume_server/matrix"
)

func TestRustVolumeArgsIncludeReadMode(t *testing.T) {
	profile := matrix.P1()
	profile.ReadMode = "redirect"
	profile.ConcurrentUploadLimitMB = 7
	profile.ConcurrentDownloadLimitMB = 9
	profile.InflightUploadTimeout = 3 * time.Second
	profile.InflightDownloadTimeout = 4 * time.Second
	profile.UploadQueueTime = 1500 * time.Millisecond

	args := rustVolumeArgs(profile, "/tmp/config", 9333, 18080, 28080, 38080, "/tmp/data")

	assertArgPair(t, args, "--readMode", "redirect")
	assertArgPair(t, args, "--concurrentUploadLimitMB", "7")
	assertArgPair(t, args, "--concurrentDownloadLimitMB", "9")
	assertArgPair(t, args, "--inflightUploadDataTimeout", "3s")
	assertArgPair(t, args, "--inflightDownloadDataTimeout", "4s")
	assertArgPair(t, args, "--uploadQueueTime", "1.5s")
}

func assertArgPair(t *testing.T, args []string, flag string, want string) {
	t.Helper()
	// Not every flag takes a value (--volume.allowUntrustedRemoteEndpoints),
	// so pairs do not line up at even indexes.
	for i := 0; i+1 < len(args); i++ {
		if args[i] == flag {
			if args[i+1] != want {
				t.Fatalf("%s value mismatch: got %q want %q", flag, args[i+1], want)
			}
			return
		}
	}
	t.Fatalf("missing %s in args: %v", flag, args)
}
