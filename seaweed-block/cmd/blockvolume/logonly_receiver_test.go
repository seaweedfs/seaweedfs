package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
)

// POC: a log-only ingress takes a replica role over its WAL-only store
// and refuses every primary role (it holds no data image).
func TestLogOnlyIngressTakesReplicaRolesAndRefusesPrimary(t *testing.T) {
	f := flags{dataAddr: "127.0.0.1:0", volumeID: "vol1", durableRoot: t.TempDir(), receiver: "log-only", logOnlyAnchor: 40}
	// Volume creation writes the floor record (epoch 0); a store whose next
	// LSN is above 1 is refused a replica role without one.
	if err := transport.InitReplicaFloor(replicaFloorPath(f), f.volumeID); err != nil {
		t.Fatal(err)
	}
	lo, err := openLogOnlyReceiver(f, storage.NewBlockStore(64, 4096))
	if err != nil {
		t.Fatal(err)
	}
	defer lo.Close()
	r := newReplicationIngress(f, lo)
	r.logOnly = true
	if lo.NextLSN() != 41 {
		t.Fatalf("next lsn %d, want 41", lo.NextLSN())
	}
	if err := r.AdmitAsReplica(1); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Stop)
	if r.listener == nil {
		t.Fatal("no replica listener after admission")
	}
	for _, peers := range []bool{true, false} {
		if err := r.FenceAsPrimaryWithPeers(2, peers); err == nil || !strings.Contains(err.Error(), "log-only receiver") {
			t.Fatalf("primary role with peers=%v: %v", peers, err)
		}
	}
}

// POC: writing a P to trim-to trims through it and answers in trim-result;
// a P past the durable end is refused there.
func TestLogOnlyTrimRequestFile(t *testing.T) {
	f := flags{volumeID: "vol1", durableRoot: t.TempDir(), receiver: "log-only"}
	lo, err := openLogOnlyReceiver(f, storage.NewBlockStore(64, 4096))
	if err != nil {
		t.Fatal(err)
	}
	defer lo.Close()
	for l := uint64(1); l <= 8; l++ {
		if err := lo.ApplyEntry(uint32(l), make([]byte, 4096), l); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := lo.Sync(); err != nil {
		t.Fatal(err)
	}
	dir := logOnlyDir(f)
	ask := func(p string) string {
		t.Helper()
		_ = os.Remove(filepath.Join(dir, "trim-result"))
		if err := os.WriteFile(filepath.Join(dir, "trim-to"), []byte(p), 0o644); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if b, err := os.ReadFile(filepath.Join(dir, "trim-result")); err == nil && len(b) > 0 {
				return string(b)
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("no trim-result for %s", p)
		return ""
	}
	if got := ask("9"); !strings.HasPrefix(got, "refused") || !strings.Contains(got, "beyond the durable end") {
		t.Fatalf("trim past durable: %q", got)
	}
	if got := ask("6"); !strings.HasPrefix(got, "ok 6") || lo.Anchor() != 6 {
		t.Fatalf("trim to 6: %q, anchor %d", got, lo.Anchor())
	}
	if got := ask("5"); !strings.Contains(got, "below the current anchor") {
		t.Fatalf("trim back: %q", got)
	}
}
