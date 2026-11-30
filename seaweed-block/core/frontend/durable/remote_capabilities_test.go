package durable

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type incompleteRemote struct {
	storage.ChunkRemote
	fullReads int
}

func (r *incompleteRemote) GetHead(context.Context) (storage.ChunkHead, error) {
	r.fullReads++
	return storage.ChunkHead{}, nil
}

func TestCloseBoundRemoteRefusesMissingCapabilities(t *testing.T) {
	inner := &incompleteRemote{}
	r := &closeBoundRemote{ChunkRemote: inner, done: context.Background()}
	if err := r.CheckCommit(context.Background(), storage.ChunkHeadVersion{}, storage.ChunkHead{}); err == nil {
		t.Error("missing CheckCommit silently passed")
	}
	if _, err := r.GetHeadRoot(context.Background()); err == nil {
		t.Error("missing GetHeadRoot silently passed")
	}
	if inner.fullReads != 0 {
		t.Errorf("root-only read fell back to %d full manifest reads", inner.fullReads)
	}
	if r.BoundsHeadStep() {
		t.Error("missing BoundsHeadStep claimed a bounded step")
	}
}

type missingCheckRemote struct {
	storage.ChunkRemote
	storage.ChunkKeyer
	storage.ChunkHeadStepBounder
	storage.ChunkHeadRootReader
}
type missingBoundRemote struct {
	storage.ChunkRemote
	storage.ChunkKeyer
	storage.ChunkCommitChecker
	storage.ChunkHeadRootReader
}
type missingRootRemote struct {
	storage.ChunkRemote
	storage.ChunkKeyer
	storage.ChunkCommitChecker
	storage.ChunkHeadStepBounder
}

func TestProviderRefusesLayoutRemoteMissingRequiredCapabilityAtStart(t *testing.T) {
	for _, missing := range []string{"CheckCommit", "BoundsHeadStep", "GetHeadRoot", "complete"} {
		t.Run(missing, func(t *testing.T) {
			fixture := newKZLayout(t)
			cfg := ProviderConfig{Impl: ImplWALStoreChunk, StorageRoot: t.TempDir(), NumBlocks: 256, BlockSize: 4096, ChunkBlocks: 16,
				ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return fixture.cat.Store(fixture.ref) },
				ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
					lr, err := chunkstore.NewLayoutRemote(fixture.cat, fixture.ref, me)
					if err != nil {
						return nil, err
					}
					switch missing {
					case "CheckCommit":
						return &missingCheckRemote{lr, lr, lr, lr}, nil
					case "BoundsHeadStep":
						return &missingBoundRemote{lr, lr, lr, lr}, nil
					case "GetHeadRoot":
						return &missingRootRemote{lr, lr, lr, lr}, nil
					default:
						return lr, nil
					}
				},
			}
			p, err := NewDurableProvider(cfg, precopyQueueView{frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 3, EndpointVersion: 1}})
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			if _, err := p.EnsureStorage("v1"); err != nil {
				t.Fatal(err)
			}
			_, err = p.RecoverVolume(context.Background(), "v1")
			if missing == "complete" {
				if err != nil {
					t.Fatalf("complete layout remote refused: %v", err)
				}
			} else if !errors.Is(err, errChunkRemoteCapabilities) {
				t.Fatalf("missing %s: want capability refusal, got %v", missing, err)
			}
			for _, s := range p.DurableStatuses() {
				if s.Operational != (missing == "complete") {
					t.Fatalf("%s operational=%v", missing, s.Operational)
				}
			}
		})
	}
}

type capabilityProbe struct {
	storage.ChunkRemote
	got       context.Context
	expected  storage.ChunkHeadVersion
	next      storage.ChunkHead
	changes   map[uint64]*storage.ChunkRef
	rootCalls int
}

var errProbeCheck = errors.New("object check refused")

func (r *capabilityProbe) CheckCommit(c context.Context, e storage.ChunkHeadVersion, n storage.ChunkHead) error {
	r.got = c
	r.expected = e
	r.next = n
	return errProbeCheck
}
func (r *capabilityProbe) CheckCommitDelta(c context.Context, e storage.ChunkHeadVersion, n storage.ChunkHead, changes map[uint64]*storage.ChunkRef) error {
	r.got = c
	r.expected = e
	r.next = n
	r.changes = changes
	return errProbeCheck
}
func (r *capabilityProbe) BoundsHeadStep() bool { return true }
func (r *capabilityProbe) GetHeadRoot(c context.Context) (storage.ChunkHead, error) {
	r.got = c
	r.rootCalls++
	return storage.ChunkHead{Gen: 17, Epoch: 3, Holder: "host-a/replica"}, nil
}
func TestCloseBoundRemoteForwardsCapabilitiesAndClose(t *testing.T) {
	done, cancel := context.WithCancel(context.Background())
	defer cancel()
	probe := &capabilityProbe{}
	r := &closeBoundRemote{ChunkRemote: probe, done: done}
	expected := storage.ChunkHeadVersion{Gen: 16, Epoch: 3}
	next := storage.ChunkHead{Gen: 17, Epoch: 3, Holder: "host-a/replica"}
	if err := r.CheckCommit(context.Background(), expected, next); !errors.Is(err, errProbeCheck) || probe.expected != expected || probe.next.Holder != next.Holder {
		t.Fatalf("check not forwarded: err=%v expected=%+v next=%+v", err, probe.expected, probe.next)
	}
	changes := map[uint64]*storage.ChunkRef{4: nil}
	if err := r.CheckCommitDelta(context.Background(), expected, next, changes); !errors.Is(err, errProbeCheck) || len(probe.changes) != 1 {
		t.Fatalf("check by change not forwarded: err=%v changes=%v", err, probe.changes)
	}
	if !r.BoundsHeadStep() {
		t.Fatal("bounded step lost")
	}
	h, err := r.GetHeadRoot(context.Background())
	if err != nil || h.Gen != 17 || h.Epoch != 3 || h.Holder != "host-a/replica" || probe.rootCalls != 1 {
		t.Fatalf("root not forwarded: %+v %v", h, err)
	}
	cancel()
	_ = r.CheckCommit(context.Background(), expected, next)
	if !errors.Is(probe.got.Err(), context.Canceled) {
		t.Fatal("CheckCommit not canceled on Close")
	}
	_, _ = r.GetHeadRoot(context.Background())
	if !errors.Is(probe.got.Err(), context.Canceled) {
		t.Fatal("GetHeadRoot not canceled on Close")
	}
	_ = r.CheckCommitDelta(context.Background(), expected, next, changes)
	if !errors.Is(probe.got.Err(), context.Canceled) {
		t.Fatal("CheckCommitDelta not canceled on Close")
	}
	probe.got = nil
	if _, err := r.CASHeadDelta(context.Background(), expected, next, changes); !errors.Is(err, errProbeCheck) || probe.got == nil || !errors.Is(probe.got.Err(), context.Canceled) {
		t.Fatalf("CASHeadDelta not forwarded with the Close binding: err=%v", err)
	}
}

// CASHeadDelta records the context it is called with (the wrapper's binding).
func (r *capabilityProbe) CASHeadDelta(c context.Context, e storage.ChunkHeadVersion, n storage.ChunkHead, changes map[uint64]*storage.ChunkRef) (uint64, error) {
	r.got = c
	r.changes = changes
	return 0, errProbeCheck
}
