package durable

import (
	"context"
	"fmt"
	"sync"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// layoutSnapshotter is the named-snapshot surface of the attached layout
// remote (chunkstore.LayoutRemote).
type layoutSnapshotter interface {
	SetSnapshot(name string, meta layout.SnapshotMeta, from uint64)
	DropSnapshot()
	TakeSnapshotErr() error
	CommitPendingSnapshot(ctx context.Context) error
	ReadHead(ctx context.Context) (layout.Head, error)
}

// snapshotLocks serializes named snapshots of one volume, so one request's
// name is never committed by another's cut.
var snapshotLocks sync.Map // volume -> *sync.Mutex

// SnapshotVolume takes a named snapshot of the volume through its attached
// layout runtime: the name and its retention facts ride on the next cut's
// commit (the engine's barrier gives the image at H); when the cut had
// nothing to publish, the current image is named by a commit of its own.
// A replay of a name already in HEAD returns the facts recorded there. A
// HEAD already at layout.MaxSnapshots refuses a new name before the cut
// opens a session, so the refusal writes nothing. A name the commit itself
// refuses (the backstop) is the typed refusal and the cut still commits
// unnamed. It returns HEAD with the name recorded
// (chunkstore.SnapshotInfoFromHead makes the request's answer).
func (p *DurableProvider) SnapshotVolume(ctx context.Context, volumeID, name string, meta layout.SnapshotMeta) (layout.Head, error) {
	if err := chunkstore.ValidateNewSnapshotName(name); err != nil {
		return layout.Head{}, err
	}
	if err := layout.CheckSnapshot(name, meta); err != nil {
		return layout.Head{}, err
	}
	r, err := p.LayoutRemote(ctx, volumeID)
	if err != nil {
		return layout.Head{}, err
	}
	sr, ok := r.(layoutSnapshotter)
	if !ok {
		return layout.Head{}, fmt.Errorf("durable: the remote of %s is not a layout runtime", volumeID)
	}
	mu, _ := snapshotLocks.LoadOrStore(volumeID, &sync.Mutex{})
	mu.(*sync.Mutex).Lock()
	defer mu.(*sync.Mutex).Unlock()

	h, err := sr.ReadHead(ctx)
	if err != nil {
		return layout.Head{}, err
	}
	if _, ok := h.Snapshots[name]; ok {
		return h, nil
	}
	// Only this path adds a name, under the volume's lock, so the count read
	// here is the one the commit would check.
	if len(h.Snapshots) >= layout.MaxSnapshots {
		return layout.Head{}, fmt.Errorf("%w: at most %d per volume; delete a snapshot, or let retention prune", layout.ErrTooManySnapshots, layout.MaxSnapshots)
	}
	// The name may only ride on a commit that holds every write this process
	// has acknowledged before this attempt: one at or past the last written
	// position now. Nothing is synced before the position is taken (the cut
	// below syncs), and the request's durable record carries no position: an
	// attempt resumed after a holder crash takes the position again, after
	// recovery, so a write acknowledged but not flushed before the crash is
	// in neither the volume nor the snapshot.
	h0, _, err := p.chunkHandle(volumeID)
	if err != nil {
		return layout.Head{}, err
	}
	sr.SetSnapshot(name, meta, h0.storage.NextLSN()-1)
	// A request that fails withdraws its name: the cut may keep its session
	// for a retry, and the name must not ride onto that later image.
	if _, err := p.CutVolume(storage.WithPublishingCut(ctx), volumeID, 0); err != nil {
		sr.DropSnapshot()
		return layout.Head{}, err
	}
	if err := sr.TakeSnapshotErr(); err != nil {
		sr.DropSnapshot()
		return layout.Head{}, err
	}
	if err := sr.CommitPendingSnapshot(ctx); err != nil {
		sr.DropSnapshot()
		return layout.Head{}, err
	}
	if h, err = sr.ReadHead(ctx); err != nil {
		return layout.Head{}, err
	}
	if _, ok := h.Snapshots[name]; !ok {
		return layout.Head{}, fmt.Errorf("durable: snapshot %q of %s is not in HEAD after its commit", name, volumeID)
	}
	return h, nil
}
