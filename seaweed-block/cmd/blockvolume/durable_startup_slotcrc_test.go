package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/host/volume"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

func startAfterCorruption(t *testing.T, cfg durable.ProviderConfig) (durableStartupOutcome, *spyHost) {
	t.Helper()
	dp, err := durable.NewDurableProvider(cfg, healthyView{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dp.Close() })
	h := &spyHost{}
	outcome, evidence, err := openAndRecoverDurable(dp, h, "v1", 5*time.Second)
	t.Logf("outcome=%v reported=%v evidence=%q err=%v", outcome, h.reported, evidence, err)
	return outcome, h
}

// V3 replaces the legacy warning-only recovery policy with nonce-bound,
// contiguous WAL recovery. Corruption below strict W must block readiness.
func TestDurableStartup_Issue51_WALStoreV3CommittedHoleBlocksReadiness(t *testing.T) {
	const childEnv = "SWBLOCK_V3_STARTUP_CRASH_PATH"
	if path := os.Getenv(childEnv); path != "" {
		s, err := storage.CreateWALStoreWithOptions(path, 16, 4096, storage.WALStoreOptions{WMode: storage.WModeStrict})
		if err != nil {
			t.Fatal(err)
		}
		s.DisableAutoFlushForRecoveryTest()
		for i := uint32(0); i < 4; i++ {
			data := make([]byte, 4096)
			data[0] = byte(0xd0 + i)
			if _, err := s.Write(i, data); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		os.Exit(0) // deliberately no Close/checkpoint; OS releases the owner lock
	}
	root := t.TempDir()
	path := filepath.Join(root, "v1.bin")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDurableStartup_Issue51_WALStoreV3CommittedHoleBlocksReadiness$")
	cmd.Env = append(os.Environ(), childEnv+"="+path)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("crash fixture: %v\n%s", err, out)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	at := int64(8192 + (70 + 4096) + 62 + 100) // v3 second record payload
	b := make([]byte, 1)
	_, re := f.ReadAt(b, at)
	b[0] ^= 0xff
	_, we := f.WriteAt(b, at)
	ce := f.Close()
	if re != nil || we != nil || ce != nil {
		t.Fatal(re, we, ce)
	}
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStore, StorageRoot: root, BlockSize: 4096, NumBlocks: 16}
	outcome, h := startAfterCorruption(t, cfg)
	if outcome != durableStartupFaulted || len(h.reported) != 1 || h.reported[0] != volume.UnhealthyWALCorrupt || len(h.blocked) == 0 {
		t.Fatalf("committed hole: outcome=%v reported=%v blocked=%v; want wal_corrupt and blocked", outcome, h.reported, h.blocked)
	}
}
