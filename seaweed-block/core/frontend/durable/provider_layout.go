package durable

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

func initializeLayoutRoot(ws *storage.WALStore) error {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return err
	}
	return ws.SetLayoutIdentity(hex.EncodeToString(id[:]), true)
}

// attachFormatLevel is the chunk layer's format level from the assignment's:
// 0 (also when absent) keeps a v1.0 store on v1.0; 1 lets the attach
// upgrade it. A higher level than this binary knows is read as 1, the
// highest format it writes.
func attachFormatLevel(assigned uint32) uint8 {
	if assigned >= 1 {
		return 1
	}
	return 0
}

// grantedLayoutLine carries the actual assignment accepted by the volume
// host. The master issues a higher epoch only after its clean proof or forced
// lease barrier; the grant is the proof, not a local clock or a HEAD read.
// layout.Start checks that a changed claim is above the HEAD it updates.
type grantedLayoutLine layout.HolderID

func (g grantedLayoutLine) OldLeaseEnded(ctx context.Context, epoch uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if g.Epoch == 0 || g.Holder == "" || g.Epoch != epoch {
		return errors.New("durable: claim does not match the granted line")
	}
	return nil
}

// startPath is the step a local root takes after its layout claim.
type startPath int

const (
	startContinue   startPath = iota // a non-fresh root continues from its own local data
	startSeed                        // a fresh root seeds its frontier at HEAD's position
	startAttachBase                  // a fresh root keeps its completed local BASE
)

// startRoot is what the start decision reads of the local store.
type startRoot interface {
	InstalledBaseLSN() (uint64, bool)
	CanSeedChunkFrontier(uint64) error
}

// canStartFrom is the one decision for the step a local root takes after its
// claim on HEAD h, with the refusal that step would give. Start asks it before
// the claim (LocalRoot.CanStartFrom) for the refusal; the attach asks it after
// the claim for the path. A completed local BASE is kept, refused only when
// HEAD is past it; another fresh root seeds at HEAD's position, refused when
// the store cannot (the seed's own precondition); a non-fresh root continues.
func canStartFrom(ws startRoot, fresh bool, h layout.Head) (startPath, error) {
	if !fresh {
		return startContinue, nil
	}
	if base, complete := ws.InstalledBaseLSN(); complete {
		if h.Position > base {
			return startAttachBase, errors.New("durable: completed BASE behind layout HEAD")
		}
		return startAttachBase, nil
	}
	return startSeed, ws.CanSeedChunkFrontier(h.Position)
}

// startLayoutRoot starts the local root on HEAD and returns the claimed HEAD
// with the clean stop of this root's lineage the claim was built on (nil:
// none), for the chunk layer's v1.0.x upgrade.
func startLayoutRoot(ctx context.Context, ws *storage.WALStore, st layout.StartStore, line layout.HolderID) (layout.Head, *storage.ChunkCleanStop, error) {
	id, fresh, ok := ws.LayoutIdentity()
	if !ok {
		return layout.Head{}, nil, errors.New("durable: legacy root has no layout identity; recreate it")
	}
	position, _, _ := ws.Boundaries()
	var proof *storage.ChunkCleanStop
	report := func(c *layout.CleanStop) {
		proof = nil
		if c != nil {
			proof = &storage.ChunkCleanStop{Position: c.Position, ClaimID: c.ClaimID}
		}
	}
	h, err := layout.Start(ctx, st, grantedLayoutLine(line), line, layout.LocalRoot{Geometry: layout.Geometry{SizeBytes: uint64(ws.NumBlocks()) * uint64(ws.BlockSize()), BlockSize: uint32(ws.BlockSize()), ChunkBytes: uint64(ws.ChunkBlocks()) * uint64(ws.BlockSize())}, ClaimID: id, Fresh: fresh, Position: position, CanStartFrom: func(h layout.Head) error { _, err := canStartFrom(ws, fresh, h); return err }, ReportCleanStop: report})
	if err != nil {
		if errors.Is(err, layout.ErrNotHolder) || errors.Is(err, layout.ErrStaleEpoch) || errors.Is(err, layout.ErrPrecondition) {
			// A HEAD held by another holder at our granted epoch, or any
			// HEAD above it, is a final refusal. A stale local root keeps
			// its own cure even when that root cannot claim this HEAD.
			observed, found, readErr := st.ReadHead(ctx)
			if readErr == nil && found && !errors.Is(err, layout.ErrStaleLocalRoot) &&
				(observed.Epoch > line.Epoch || observed.Epoch == line.Epoch && observed.Holder != line.Holder) {
				err = errors.Join(err, storage.ErrChunkLayerFenced, errChunkForeignClaim)
			}
		}
		return layout.Head{}, nil, fmt.Errorf("durable: layout Start: %w", err)
	}
	return h, proof, nil
}

// LayoutHolder returns only the identity of the successfully attached Start.
// Pending, failed and replaced attachments provide no cleaning authority.
func (p *DurableProvider) LayoutHolder(ctx context.Context, volume string) (layout.HolderID, error) {
	if err := ctx.Err(); err != nil {
		return layout.HolderID{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.volumes[volume]
	if p.closed || h == nil || h.chunk == nil || h.layoutHolder.ClaimID == "" {
		return layout.HolderID{}, ErrNotChunkVolume
	}
	return h.layoutHolder, nil
}

// LayoutRemote returns the single runtime cached by a successful attachment.
// Callers must not construct another remote for the same attachment.
func (p *DurableProvider) LayoutRemote(ctx context.Context, volume string) (storage.ChunkRemote, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.volumes[volume]
	if p.closed || h == nil || h.chunk == nil || h.layoutHolder.ClaimID == "" || h.layoutRemote == nil {
		return nil, ErrNotChunkVolume
	}
	return h.layoutRemote, nil
}

type layoutBoundRemote struct {
	*closeBoundRemote
	keyer storage.ChunkKeyer
}

func (r *layoutBoundRemote) ChunkKey(index uint64, sum [32]byte) string {
	return r.keyer.ChunkKey(index, sum)
}

func (r *layoutBoundRemote) Abort() { r.ChunkRemote.Abort() }

type layoutStopRemote interface {
	AbortOpenSession(context.Context) (string, error)
	ReadHead(context.Context) (layout.Head, error)
}

func settleLayoutStop(ctx context.Context, remote layoutStopRemote, me layout.HolderID) (storage.DetachSettlement, storage.ChunkCutResult, error) {
	outcome, err := remote.AbortOpenSession(ctx)
	if errors.Is(err, storage.ErrChunkLayerFenced) {
		return storage.DetachFenced, storage.ChunkCutResult{}, nil
	}
	if err != nil {
		return 0, storage.ChunkCutResult{}, err
	}
	if outcome != "aborted" && outcome != "idle" && outcome != "detached" {
		return 0, storage.ChunkCutResult{}, ErrDetachOutcomeUnknown
	}
	// Even a successful conditional abort needs a fresh HEAD read: a commit
	// delivered just before that abort may have detached the volume instead.
	h, err := remote.ReadHead(ctx)
	if err != nil {
		return 0, storage.ChunkCutResult{}, err
	}
	if h.Epoch != me.Epoch || h.Holder != me.Holder || h.ClaimID != me.ClaimID {
		return storage.DetachFenced, storage.ChunkCutResult{}, nil
	}
	if h.State == layout.StateDetached {
		return storage.DetachApplied, layoutDetachResult(h), nil
	}
	if h.State == layout.StateLive && h.Activity.Kind == layout.ActIdle && outcome != "detached" {
		return storage.DetachNotPublished, storage.ChunkCutResult{}, nil
	}
	return 0, storage.ChunkCutResult{}, ErrDetachOutcomeUnknown
}

func layoutDetachResult(h layout.Head) storage.ChunkCutResult {
	return storage.ChunkCutResult{H: h.Position, Head: storage.ChunkHead{Gen: h.Gen, Epoch: h.Epoch, Holder: h.Holder, RemoteLSN: h.Position, State: storage.ChunkHeadDetached, DetachedBy: &storage.ChunkDetachedBy{Holder: h.Holder, Epoch: h.Epoch, Gen: h.Gen}}}
}
