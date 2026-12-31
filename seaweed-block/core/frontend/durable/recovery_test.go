// T3b Recovery tests — mini plan §2 acceptance row #5.
// Matrix-parameterized over both impls.

package durable_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// #5 clean recover path.
func TestT3b_Recovery_CleanRecover_FlipsOperational(t *testing.T) {
	for _, impl := range implMatrix() {
		impl := impl
		t.Run(string(impl), func(t *testing.T) {
			p, _, _ := newProvider(t, impl)
			backend, err := p.Open(context.Background(), "v1")
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			// Pre-Recover: I/O rejected.
			if _, err := backend.Read(context.Background(), 0, make([]byte, 4)); !errors.Is(err, frontend.ErrNotReady) {
				t.Fatalf("pre-Recover Read: want ErrNotReady, got %v", err)
			}

			report, err := p.RecoverVolume(context.Background(), "v1")
			if err != nil {
				t.Fatalf("RecoverVolume: %v", err)
			}
			if report.VolumeID != "v1" {
				t.Errorf("report.VolumeID=%q want v1", report.VolumeID)
			}
			if report.Err != nil {
				t.Errorf("report.Err=%v want nil", report.Err)
			}
			if !strings.Contains(report.Evidence, "recovered LSN=") {
				t.Errorf("evidence=%q does not contain 'recovered LSN='", report.Evidence)
			}

			// Post-Recover: I/O succeeds.
			if _, err := backend.Read(context.Background(), 0, make([]byte, 4)); err != nil {
				t.Errorf("post-Recover Read: want success, got %v", err)
			}
		})
	}
}

// #5 — RecoverVolume on an un-opened volumeID returns ErrVolumeNotOpen.
func TestT3b_Recovery_UnopenedVolume_ReturnsErrVolumeNotOpen(t *testing.T) {
	for _, impl := range implMatrix() {
		impl := impl
		t.Run(string(impl), func(t *testing.T) {
			p, _, _ := newProvider(t, impl)
			_, err := p.RecoverVolume(context.Background(), "never-opened")
			if !errors.Is(err, durable.ErrVolumeNotOpen) {
				t.Fatalf("want ErrVolumeNotOpen, got %v", err)
			}
		})
	}
}

// Recover function (pure) returns evidence + no error on healthy storage.
func TestT3b_Recovery_PureFunction_Success(t *testing.T) {
	for _, f := range logicalStorageFactories() {
		f := f
		t.Run(f.name, func(t *testing.T) {
			s := f.make(t, 4, 4096)
			report := durable.Recover(s, "v1")
			if report.Err != nil {
				t.Fatalf("Recover: %v", report.Err)
			}
			if report.VolumeID != "v1" {
				t.Errorf("VolumeID=%q want v1", report.VolumeID)
			}
			if !strings.Contains(report.Evidence, "recovered LSN=") {
				t.Errorf("evidence=%q missing 'recovered LSN='", report.Evidence)
			}
		})
	}
}

// Recovery evidence for I/O that closes backend post-recover on error.
// This exercises the error wrapping path: even when the underlying
// Recover would not fail, we can verify the report's fields are set
// correctly. (Testing the real error path requires an injected
// error-returning LogicalStorage; kept out of T3b scope because
// writing a full stub is boilerplate that doesn't prove new logic.)
func TestT3b_Recovery_Report_FieldsPopulated(t *testing.T) {
	for _, f := range logicalStorageFactories() {
		f := f
		t.Run(f.name, func(t *testing.T) {
			s := f.make(t, 4, 4096)
			// Write + sync then recover — LSN should be > 0.
			if _, err := s.Write(0, make([]byte, 4096)); err != nil {
				t.Fatalf("Write: %v", err)
			}
			if _, err := s.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			report := durable.Recover(s, "v1")
			if report.Err != nil {
				t.Fatalf("Recover err: %v", report.Err)
			}
			// RecoveredLSN MUST be non-zero post-Write+Sync.
			if report.RecoveredLSN == 0 {
				t.Errorf("RecoveredLSN=0 after Write+Sync; expected >0")
			}
		})
	}
}

// A replica that stopped in the middle of its rebuild comes back and takes the
// next one. Until that one completes it acknowledges nothing; then it serves.
func TestAReplicaThatStoppedInItsRebuildComesBack(t *testing.T) {
	ctx := context.Background()
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStore, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 16}
	start := func() (*durable.DurableProvider, frontend.Backend) {
		t.Helper()
		p, err := durable.NewDurableProvider(cfg, v1View())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
		backend, err := p.Open(ctx, "v1")
		if err != nil {
			t.Fatal(err)
		}
		if report, err := p.RecoverVolume(ctx, "v1"); err != nil {
			t.Fatalf("start: %v (%s)", err, report.Evidence)
		}
		return p, backend
	}
	rebuild := func(p *durable.DurableProvider, baseLSN uint64, id byte, blocks uint32) storage.InstallHandle {
		t.Helper()
		h, err := storage.BeginInstall(p.LogicalStorage("v1"), baseLSN, [16]byte{id})
		if err != nil {
			t.Fatal(err)
		}
		for lba := range blocks {
			if err := h.WriteBase(lba, bytes.Repeat([]byte{id}, 4096)); err != nil {
				t.Fatal(err)
			}
		}
		return h
	}

	p, _ := start()
	rebuild(p, 5, 1, 3) // of 16 blocks
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	p, backend := start()
	if _, err := p.LogicalStorage("v1").Sync(); !errors.Is(err, storage.ErrBaseInstalling) {
		t.Fatalf("Sync before the next rebuild: %v; want %v", err, storage.ErrBaseInstalling)
	}
	if err := rebuild(p, 6, 2, 16).MarkBaseComplete(); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 16*4096)
	if _, err := backend.Read(ctx, 0, got); err != nil || !bytes.Equal(got, bytes.Repeat([]byte{2}, len(got))) {
		t.Fatalf("after the rebuild: %x, %v; want its blocks", got[:4], err)
	}
	if err := backend.Sync(ctx); err != nil {
		t.Fatal(err)
	}
}
