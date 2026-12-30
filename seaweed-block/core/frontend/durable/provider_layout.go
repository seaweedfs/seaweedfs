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

// seedTargetCopy seeds a target's fresh copy at position p (a test replaces it
// to make the seed fail).
var seedTargetCopy = func(ws *storage.WALStore, p uint64) error { return ws.SeedChunkFrontier(p) }

// startLayoutAt is OpenAt's opening: a fresh copy is seeded at the
// position P of the record Detached at exactly at, read at that g, BEFORE the
// claim (a failed seed sends no claim; a copy that already holds P, or a Live
// record naming this copy, is never reseeded); then layout.StartAt: rule 4
// first, else the claim at at. An opening sent and refused or unanswered
// stops the process (ErrOpeningStopped).
func startLayoutAt(ctx context.Context, ws *storage.WALStore, st layout.StartStore, h *volHandle, holder string, endpoint layout.Endpoint, at layout.At) (layout.Head, error) {
	id, fresh, ok := ws.LayoutIdentity()
	if !ok {
		return layout.Head{}, errors.New("durable: legacy root has no layout identity; recreate it")
	}
	position, _, _ := ws.Boundaries()
	rec, found, err := st.ReadHead(ctx)
	if err != nil {
		return layout.Head{}, err
	}
	if marked, _ := ws.ChunkStateMarker(); fresh && !marked && found && layout.AtMatches(rec, at) && position < rec.Position {
		if err := h.backend.seedAndRebase(func() error { return seedTargetCopy(ws, rec.Position) }); err != nil {
			return layout.Head{}, fmt.Errorf("durable: seed the target's copy at %d before its claim: %w", rec.Position, err)
		}
		position, _, _ = ws.Boundaries()
	}
	geo := layout.Geometry{SizeBytes: uint64(ws.NumBlocks()) * uint64(ws.BlockSize()), BlockSize: uint32(ws.BlockSize()), ChunkBytes: uint64(ws.ChunkBlocks()) * uint64(ws.BlockSize())}
	claimed, _ := ws.ChunkStateMarker() // marked at a landed claim's attach
	if err := h.making.end(); err != nil {
		return layout.Head{}, err
	}
	hd, err := layout.StartAt(ctx, st, holder, endpoint, layout.LocalRoot{Geometry: geo, ClaimID: id, Fresh: fresh, Claimed: claimed, Position: position}, at)
	if err != nil && (errors.Is(err, layout.ErrWriteUnknown) || errors.Is(err, layout.ErrPrecondition)) {
		return layout.Head{}, fmt.Errorf("%w: %w", ErrOpeningStopped, err)
	}
	if err != nil && finalLayoutStartRefusal(err) { // every opening here is of a named volume
		return layout.Head{}, namedRefusal(ctx, st, holder, id, &at, err)
	}
	return hd, err
}

// ErrOpeningStopped: this process's opening write was refused or its answer
// is unknown; the process serves nothing and sends nothing more. Restart it.
var ErrOpeningStopped = errors.New("durable: this process's opening write was refused or its answer is unknown: it stops (restart the process; the next one opens by its own write)")

// formatLevelRefusal refuses, before any record write, an opening at the
// assigned level 0 over a version-0 record of a store already marked v1.1:
// the attach after it would be refused (storage.ErrFormatLevelBehindStore),
// so the opening write is not made. A version-1 record gives its own level.
func formatLevelRefusal(ws *storage.WALStore, h layout.Head, level uint8) error {
	if h.Version >= layout.HeadVersion1 || level >= 1 {
		return nil
	}
	if marked, _ := ws.ChunkStateMarker(); marked {
		return storage.ErrFormatLevelBehindStore
	}
	return nil
}

// startLayoutRoot starts the local root on HEAD and returns the claimed HEAD
// with the clean stop of this root's lineage the claim was built on (nil:
// none), for the chunk layer's v1.0.x upgrade.
func startLayoutRoot(ctx context.Context, ws *storage.WALStore, st layout.StartStore, line layout.HolderID, level uint8) (layout.Head, *storage.ChunkCleanStop, error) {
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
	h, err := layout.Start(ctx, st, grantedLayoutLine(line), line, layout.LocalRoot{Geometry: layout.Geometry{SizeBytes: uint64(ws.NumBlocks()) * uint64(ws.BlockSize()), BlockSize: uint32(ws.BlockSize()), ChunkBytes: uint64(ws.ChunkBlocks()) * uint64(ws.BlockSize())}, ClaimID: id, Fresh: fresh, Position: position, CanStartFrom: func(h layout.Head) error {
		if err := formatLevelRefusal(ws, h, level); err != nil {
			return err
		}
		_, err := canStartFrom(ws, fresh, h)
		return err
	}, ReportCleanStop: report})
	// A volume without a name (this path opens only those; a named one opens
	// by startLayoutAt) keeps the public line's answers: a refused opening is
	// a final refusal when another holds the record at or above the granted
	// epoch, else retryable; it does not stop the process.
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
		// The guard's refusal is itself the proof that the volume is named (a
		// born record has no VOLUME record to read again).
		if finalLayoutStartRefusal(err) && (errors.Is(err, layout.ErrNamedNeedsStartAt) || namedVolume(ctx, st)) {
			err = namedRefusal(ctx, st, line.Holder, id, nil, err)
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

func (r *layoutBoundRemote) SessionsNeedNoYield() bool {
	if k, ok := r.keyer.(storage.ChunkSessionKeeper); ok {
		return k.SessionsNeedNoYield()
	}
	return false
}

func (r *layoutBoundRemote) KeyInSession(key string) bool {
	if k, ok := r.keyer.(storage.ChunkSessionKeyer); ok {
		return k.KeyInSession(key)
	}
	return true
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

// ErrNamedOpeningRefused: a named volume's opening is refused for good.
var ErrNamedOpeningRefused = errors.New("durable: the named volume's opening is refused for good")

// namedRefusal shows a named volume's final refusal with its cure only where
// the record read now proves one: published or deleted, it cannot be opened;
// Live naming another holder or another copy, the operator's recovery; past
// the start's version, a start with the current version. Otherwise (absent or
// unread record, or a Live record naming this very copy) the cause only.
func namedRefusal(ctx context.Context, st layout.StartStore, host, copyID string, at *layout.At, err error) error {
	rec, found, rerr := st.ReadHead(ctx)
	read := rerr == nil && found
	cure := ""
	switch {
	case errors.Is(err, layout.ErrPublished) || read &&
		(rec.State == layout.StatePublished || rec.State == layout.StateDeleting || rec.State == layout.StateDeleted):
		cure = "it cannot be opened (a published image starts a new volume; a deleted volume is gone)"
	case read && rec.State == layout.StateLive && rec.ClaimID == copyID && errors.Is(err, layout.ErrRestoreOnRecordsCopy):
		// THE SAME COPY FIRST: the restore's own refusal already names the
		// record's host and says what to do; nothing is added to it.
	case read && rec.State == layout.StateLive && rec.ClaimID == copyID && rec.Holder != host:
		// The same copy under another host name (the root carried to another
		// machine, or the host renamed): a host mismatch alone shows no loss.
		cure = fmt.Sprintf("this root IS the copy the record names (copy id %s, history %d); the record names host %q and this process runs as host %q: start the volume by name as host %q with this root", rec.ClaimID, rec.History(), rec.Holder, host, rec.Holder)
	case read && rec.State == layout.StateLive && rec.ClaimID != copyID:
		cure = fmt.Sprintf("the record names host %q, copy id %s, at history %d: this local copy is not that copy. If that host is this one, look for the record's copy first: %s. THE OPERATOR RULE: do not start the volume from this root again, on any host; keep the root and do not delete it by hand (only sw-block host removes an old copy safely, on a disk that was given to it) and use a fresh --durable-root: by name once the volume is paused, or by the operator's recovery (a restore) only when the holder the record names is gone and fenced: another holder alone never justifies one. The product refuses a copy it can tell has served, not every old copy, so the rule is the operator's. Any writes that only this copy holds are given up", rec.Holder, rec.ClaimID, rec.History(), layout.WhereACopyMayBe)
	case read && rec.State == layout.StateDetached && at != nil && !layout.AtMatches(rec, *at):
		cure = "the record is past the version this start names: start it again only with the record's current version"
	}
	if cure == "" {
		return fmt.Errorf("%w: %w", ErrNamedOpeningRefused, err)
	}
	return fmt.Errorf("%w: %s: %w", ErrNamedOpeningRefused, cure, err)
}

// namedVolume reports that st holds a named volume: its record carries a
// birth (the born form), or its VOLUME record names it named (the older
// object-named form).
func namedVolume(ctx context.Context, st layout.StartStore) bool {
	if h, found, err := st.ReadHead(ctx); err == nil && found {
		if _, born := h.Birth(); born {
			return true
		}
	}
	vs, ok := st.(interface {
		ReadVolumeRecord(context.Context) (layout.Volume, bool, error)
	})
	if !ok {
		return false
	}
	v, found, err := vs.ReadVolumeRecord(ctx)
	return err == nil && found && v.Named()
}
