package durable_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// cutAfterThePass cuts, retrying while the upgrade's compare pass holds cuts
// (its typed in_progress answer, retryable); any other error fails.
func cutAfterThePass(t *testing.T, p *durable.DurableProvider) error {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		_, err := p.CaptureVolume(context.Background(), "v1")
		var pass *storage.ErrUpgradePassInProgress
		if !errors.As(err, &pass) || time.Now().After(deadline) {
			return err
		}
	}
}

func levelView(epoch, ev uint64, level uint32) *stubView {
	p := healthyProj(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: epoch, EndpointVersion: ev})
	p.FormatLevel = level
	return newStubView(p)
}

// headVersion reads the volume's HEAD as stored (its serialized bytes,
// decoded strictly), never a remote's in-memory flag.
func headVersion(t *testing.T, fixture *testutil.LayoutFixture) int {
	t.Helper()
	st, err := fixture.Catalog.Store(fixture.Ref)
	if err != nil {
		t.Fatal(err)
	}
	h, found, err := st.ReadHead(context.Background())
	if err != nil || !found {
		t.Fatalf("read HEAD: found %v, %v", found, err)
	}
	raw, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if h.Version >= layout.HeadVersion1 != bytes.Contains(raw, []byte(`"version":1`)) {
		t.Fatalf("HEAD version %d disagrees with its bytes %s", h.Version, raw)
	}
	return int(h.Version)
}

// Through the provider and the real layout store: the assignment's format
// level decides the HEAD bytes a cut writes, across a restart. At level 0
// every cut writes a version-0 HEAD, before and after the restart; at level
// 1 the first cut writes version 1, and the cut after the restart keeps it.
func TestTheAssignedLevelDecidesTheStoredHeadAcrossARestart(t *testing.T) {
	for _, tc := range []struct {
		level uint32
		want  int
	}{{0, 0}, {1, 1}} {
		t.Run(map[uint32]string{0: "level 0", 1: "level 1"}[tc.level], func(t *testing.T) {
			fixture := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
			root := t.TempDir()
			for round, view := range []*stubView{levelView(3, 1, tc.level), levelView(4, 2, tc.level)} {
				p := layoutChunkProvider(t, root, fixture, view, 0)
				s := openRecovered(t, p)
				if _, err := s.Write(uint32(33+round), block(byte(0x30+round))); err != nil {
					t.Fatal(err)
				}
				if err := cutAfterThePass(t, p); err != nil {
					t.Fatalf("round %d cut: %v", round, err)
				}
				if got := headVersion(t, fixture); got != tc.want {
					t.Fatalf("round %d (restart %v) at level %d: stored HEAD version %d, want %d", round, round > 0, tc.level, got, tc.want)
				}
				if err := p.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
