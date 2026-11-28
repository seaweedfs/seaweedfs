package durable_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type statusCutRemote struct {
	*chunkstore.LayoutRemote
	held             bool
	entered, release chan struct{}
	once             sync.Once
}

func (r *statusCutRemote) CASHead(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead) (uint64, error) {
	if r.held {
		r.once.Do(func() { close(r.entered) })
		select {
		case <-r.release:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return r.LayoutRemote.CASHead(ctx, expected, next)
}
func TestDurableStatusExposesTheCurrentCutWithoutWaitingForCommit(t *testing.T) {
	fixture := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
	remote := &statusCutRemote{entered: make(chan struct{}), release: make(chan struct{})}
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: pcBlocks, ChunkBlocks: pcChunkBlocks}
	fixture.Configure(&cfg)
	cfg.ChunkLayoutRemoteFor = func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
		inner, err := chunkstore.NewLayoutRemote(fixture.Catalog, fixture.Ref, me)
		if err != nil {
			return nil, err
		}
		remote.LayoutRemote = inner
		return remote, nil
	}
	p, err := durable.NewDurableProvider(cfg, &parkView{stubView: v1View()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	openRecovered(t, p)
	store, err := p.EnsureStorage("v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.Write(1, block(0x41)); err != nil {
		t.Fatal(err)
	}
	beforeCounts := boundedCutDurableStatuses(t, p)[0].HeadWrites
	remote.held = true
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(remote.release) }); cancel() })
	done := make(chan error, 1)
	go func() { _, err := p.CaptureVolume(ctx, "v1"); done <- err }()
	select {
	case <-remote.entered:
	case <-ctx.Done():
		t.Fatal("commit not reached")
	}
	status := boundedCutDurableStatuses(t, p)
	if len(status) != 1 || status[0].Chunk == nil || status[0].Chunk.CurrentCut == nil || status[0].Chunk.CurrentCut.Phase != "commit" {
		t.Fatalf("status=%+v", status)
	}
	if status[0].HeadWrites[layout.CauseSessionBegin] != beforeCounts[layout.CauseSessionBegin]+1 || status[0].HeadWrites[layout.CauseCommit] != beforeCounts[layout.CauseCommit] {
		t.Fatalf("held commit counts=%v before=%v", status[0].HeadWrites, beforeCounts)
	}
	wire, err := json.Marshal(status)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(wire), `"CurrentCut"`) != 1 {
		t.Fatalf("CurrentCut must have one public location: %s", wire)
	}
	snapshot := *status[0].Chunk.CurrentCut
	release.Do(func() { close(remote.release) })
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("capture did not return")
	}
	afterCounts := boundedCutDurableStatuses(t, p)[0].HeadWrites
	if afterCounts[layout.CauseCommit] != beforeCounts[layout.CauseCommit]+1 || status[0].HeadWrites[layout.CauseCommit] != beforeCounts[layout.CauseCommit] {
		t.Fatalf("ack count or immutable snapshot: after=%v held=%v", afterCounts, status[0].HeadWrites)
	}
	if boundedCutDurableStatuses(t, p)[0].Chunk.CurrentCut != nil {
		t.Fatal("idle CurrentCut still present")
	}
	if *status[0].Chunk.CurrentCut != snapshot {
		t.Fatal("a returned status snapshot changed")
	}
}

func boundedCutDurableStatuses(t *testing.T, p *durable.DurableProvider) []durable.VolumeStatus {
	t.Helper()
	answer := make(chan []durable.VolumeStatus, 1)
	go func() { answer <- p.DurableStatuses() }()
	select {
	case status := <-answer:
		return status
	case <-time.After(time.Second):
		t.Fatal("durable status waited for cut I/O")
		return nil
	}
}
