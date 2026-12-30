package durable

// walstore-chunk: attaching the storage chunk layer to a provider volume.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/hostlimit"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// ErrNotChunkVolume is returned by the chunk operations for a volume that
// has no attached chunk layer (another impl, or not recovered yet).
var ErrNotChunkVolume = errors.New("durable: volume has no chunk layer")

// ErrChunkAwaitingAuthority is returned by the chunk operations for a
// recovered volume whose layer is not attached yet because the master's
// assignment is not visible in the projection.
var ErrChunkAwaitingAuthority = errors.New("durable: chunk layer awaiting master authority")

// ChunkGeometry is a chunk volume's shape as this host serves it.
type ChunkGeometry struct {
	NumBlocks   uint64
	BlockSize   uint32
	ChunkBlocks uint32
	// FormatLevel is the format level the chunk layer will attach at (with
	// HEAD's version it decides whether the layer commits by change, which
	// an object-named volume needs).
	FormatLevel uint8
}

// ErrChunkNotPrimary and ErrChunkEpochStale are the causes of a cut the
// capture admission refused (wrapped with storage.ErrChunkCaptureRefused):
// the projection is not a healthy primary of the volume here (the caller
// goes elsewhere), or its lineage moved since the layer attached (a new
// attach is needed).
var (
	ErrChunkNotPrimary = errors.New("durable: not a healthy primary for the chunk layer")
	ErrChunkEpochStale = errors.New("durable: chunk layer lineage moved since attach")
)

// ErrChunkStaleLocalRoot refuses to attach an existing local volume whose
// HEAD another holder has published: the local image predates that HEAD
// (a workspace that moved away and back), so serving or cutting it would
// lose the other holder's acknowledged writes. It wraps
// storage.ErrChunkLayerFenced: the volume is not served and the attach is
// not retried. Removing the local volume lets the next attach start fresh
// from HEAD.
var ErrChunkStaleLocalRoot = errors.New("durable: local volume predates a HEAD published by another holder")

var (
	errProviderClosed          = errors.New("durable: provider closed")
	errChunkForeignClaim       = errors.New("durable: HEAD claim refused by another holder")
	errChunkNoAuthority        = errors.New("durable: projection carries no master authority for the chunk layer")
	errChunkRemoteCapabilities = errors.New("durable: layout remote requires CheckCommit, BoundsHeadStep and GetHeadRoot")
)

const (
	// chunkAuthorityPoll is how often a volume awaiting authority checks
	// the projection.
	chunkAuthorityPoll = 20 * time.Millisecond
	// chunkAttachTimeout bounds each remote call of a deferred attach
	// attempt (the attach check, the layout Start, and the layer's remote
	// reads), never the attempt's volume-sized local work, which reports
	// RecoveryAttach progress instead. A failed attempt is retried after
	// chunkAttachRetry.
	chunkAttachTimeout = 30 * time.Second
	chunkAttachRetry   = time.Second
)

// chunkLineage is the authority a chunk layer publishes under: the
// projection identity at attach time. Every capture admission requires the
// current projection to be healthy and to carry this same lineage; a moved
// lineage refuses the cut instead of publishing under the old epoch.
type chunkLineage struct {
	volumeID, replicaID string
	epoch, endpoint     uint64
}

// chunkAuthority: the projection names this volume, is healthy and carries
// a master-assigned epoch. Before the master's assignment is applied (the
// host blocks it until local recovery is done) the projection has epoch 0
// and is not healthy; a layer is never attached under that.
func chunkAuthority(proj frontend.Projection, volumeID string) bool {
	return chunkAssignment(proj, volumeID) && proj.Healthy
}

// A sealed recovery is non-serving but its assigned identity can still answer
// the read-only plain-seal replay (INV-WS-SEAL-REPLAY-001).
func chunkAssignment(proj frontend.Projection, volumeID string) bool {
	return proj.VolumeID == volumeID && proj.Epoch > 0 && proj.ReplicaID != ""
}

// chunkAuthorityGap names the projection fields that fail chunkAuthority,
// for the logs ("" when none fails).
func chunkAuthorityGap(proj frontend.Projection, volumeID string) string {
	var gap []string
	if proj.VolumeID != volumeID {
		gap = append(gap, fmt.Sprintf("volume=%q", proj.VolumeID))
	}
	if !proj.Healthy {
		gap = append(gap, "healthy=false")
	}
	if proj.Epoch == 0 {
		gap = append(gap, "epoch=0")
	}
	if proj.ReplicaID == "" {
		gap = append(gap, `replica=""`)
	}
	return strings.Join(gap, " ")
}

// recoverChunk runs after a successful local Recover, generation gen. It
// attaches the layer when the projection already carries master authority
// and reports true. Otherwise it starts an authority wait bound to gen
// (which attaches as soon as the assignment is applied) and reports
// false: the volume is recovered but stays non-operational until then.
// The caller holds h.attachMu and is registered with Close.
func (p *DurableProvider) recoverChunk(ctx context.Context, volumeID string, h *volHandle, gen uint64) (bool, error) {
	err := p.attachChunk(ctx, volumeID, h)
	if errors.Is(err, errChunkNoAuthority) {
		p.startChunkAuthorityWait(volumeID, h, gen)
		return false, nil
	}
	if (errors.Is(err, storage.ErrChunkLayerFenced) &&
		(!errors.Is(err, ErrChunkStaleLocalRoot) || errors.Is(err, errChunkForeignClaim))) ||
		finalLayoutStartRefusal(err) {
		p.endChunkStartup(h, gen, err)
	}
	return err == nil, err
}

// finalLayoutStartRefusal distinguishes a store's definite Start refusal
// from an unavailable read or a conditional-write race that may be retried.
// A detached HEAD has its separate replay-retained disposition below.
func finalLayoutStartRefusal(err error) bool {
	return errors.Is(err, layout.ErrStaleLocalRoot) || errors.Is(err, layout.ErrMissingLocalRoot) ||
		errors.Is(err, layout.ErrGeometryMismatch) || errors.Is(err, layout.ErrHeadAbsent) ||
		errors.Is(err, layout.ErrVolumeDeleting) || errors.Is(err, layout.ErrStaleEpoch) ||
		errors.Is(err, layout.ErrNotHolder) || errors.Is(err, layout.ErrIdentity) ||
		errors.Is(err, layout.ErrCorrupt) || errors.Is(err, layout.ErrMalformed) ||
		errors.Is(err, layout.ErrMissing) || errors.Is(err, layout.ErrHeadTooLarge) ||
		errors.Is(err, chunkstore.ErrLegacyStore) || errors.Is(err, ErrOpeningStopped) ||
		errors.Is(err, layout.ErrPublished) || errors.Is(err, layout.ErrNotAtVersion) || errors.Is(err, layout.ErrNamedNeedsStartAt) ||
		errors.Is(err, layout.ErrNotAtRestore) || errors.Is(err, layout.ErrRestoreOnRecordsCopy) || errors.Is(err, layout.ErrRestoreUnfenced) ||
		errors.Is(err, ErrNamedOpeningRefused)
}

// startChunkAuthorityWait starts the authority wait of recovery gen,
// registered with Close like a recovery. A wait of an earlier recovery
// sees it is stale and exits on its own.
func (p *DurableProvider) startChunkAuthorityWait(volumeID string, h *volHandle, gen uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || h.waitGen == gen {
		return
	}
	h.waitGen = gen
	p.inflight.Add(1)
	go p.chunkAuthorityWait(volumeID, h, gen)
}

// current reports whether gen is still the latest recovery of h.
func (p *DurableProvider) current(h *volHandle, gen uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return h.recoverGen == gen
}

func (p *DurableProvider) chunkAuthorityWait(volumeID string, h *volHandle, gen uint64) {
	defer p.inflight.Done()
	limit := p.cfg.ChunkAssignmentTimeout
	if limit <= 0 {
		limit = 30 * time.Second
	}
	start := time.Now()
	bound := fmt.Sprintf("up to %s", limit)
	if p.cfg.ChunkMasterWait != nil {
		bound = fmt.Sprintf("%s of answered contact with the master", limit)
	}
	log.Printf("durable: chunk layer for volume=%s waits for master authority (%s): projection lacks %s",
		volumeID, bound, chunkAuthorityGap(p.view.Projection(), volumeID))
	// The wait's bound is the master's: the startup stall window pauses
	// while authority is missing and restarts at each grant, before any local
	// attach work, so a stuck attach is still a stall; authority lost again
	// before an attach pauses it again.
	setPaused := func(bool) {}
	if aw := p.cfg.AuthorityWait; aw != nil {
		paused := false
		setPaused = func(want bool) {
			if want != paused {
				paused = want
				aw(want)
			}
		}
		setPaused(true)
		defer setPaused(false)
	}
	ended := "superseded by a later recovery"
	defer func() {
		log.Printf("durable: chunk authority wait for volume=%s ended after %s: %s", volumeID, time.Since(start), ended)
	}()
	retained := false // this generation already chose sealed replay or diagnostics
	// expired: the wait gave up (deadline, or a permanent refusal). The
	// bound is checked between attempts, never around growing attach work.
	expired := false
	// The assignment allowance is polled between attempts, just like the
	// master's wait. It must not cancel an in-progress manifest read.
	waitCtx, endWait := context.WithCancel(p.closeCtx)
	defer endWait()
	// gaveUp: a permanent refusal, or the host's one bound for this wait has
	// passed (the window opens at the first reply after this wait started;
	// none while the master gives no reply or refuses the node). Without a
	// master wait, use the fixed assignment allowance from this wait's start.
	gaveUp := func() bool {
		if p.cfg.ChunkMasterWait == nil {
			return !time.Now().Before(start.Add(limit))
		}
		deadline, final := p.cfg.ChunkMasterWait(start)
		return final || (!deadline.IsZero() && !time.Now().Before(deadline))
	}
	defer func() {
		if retained || !(expired || errors.Is(waitCtx.Err(), context.DeadlineExceeded)) {
			return
		}
		// The old wait must not overwrite a newer recovery's readiness.
		h.attachMu.Lock()
		defer h.attachMu.Unlock()
		if p.current(h, gen) && h.chunk == nil {
			ended = fmt.Sprintf("assignment unavailable, not serving (projection lacks %s)", chunkAuthorityGap(p.view.Projection(), volumeID))
			why := "master wait ended"
			if p.cfg.ChunkMasterWait == nil {
				why = context.DeadlineExceeded.Error()
			}
			h.backend.SetOperational(false, "chunk assignment unavailable: "+why)
			p.endChunkStartup(h, gen, nil)
		}
	}()
	defer func() {
		p.mu.Lock()
		if h.waitGen == gen {
			h.waitGen = 0
		}
		p.mu.Unlock()
	}()
	t := time.NewTicker(chunkAuthorityPoll)
	defer t.Stop()
	attempts := 0
	for {
		select {
		case <-waitCtx.Done():
			ended = "provider closed"
			if errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
				ended = "deadline"
			}
			return
		case <-t.C:
		}
		if !p.current(h, gen) {
			return // a later recovery (successful or failed) owns the volume
		}
		proj := p.view.Projection()
		if !chunkAuthority(proj, volumeID) {
			setPaused(true) // missing (again): the master's wait
			// Authority first: a grant that arrives on the same tick as the
			// bound attaches instead of giving up.
			if gaveUp() {
				expired, ended = true, "master wait ended (bound reached or permanent refusal)"
				return
			}
			continue
		}
		// A first grant wins on the bound's tick. Later attempts must not
		// start after expiry during the retry backoff or the next poll.
		if attempts > 0 && gaveUp() {
			expired, ended = true, "assignment allowance ended before attach retry"
			return
		}
		setPaused(false) // granted: the attach below is local work again
		if attempts++; attempts == 1 {
			log.Printf("durable: chunk layer for volume=%s: master authority after %s (replica=%q epoch=%d endpoint=%d); first attach attempt",
				volumeID, time.Since(start), proj.ReplicaID, proj.Epoch, proj.EndpointVersion)
		}
		h.attachMu.Lock()
		if !p.current(h, gen) { // re-checked under the per-volume serialization
			h.attachMu.Unlock()
			return
		}
		// No bound on the attempt as a whole: each remote call carries
		// chunkAttachTimeout, local work reports progress.
		err := p.attachChunk(waitCtx, volumeID, h)
		if err == nil {
			err = chunkFenced(volumeID, h)
		}
		if err == nil && !h.chunkDetach {
			h.backend.SetOperational(true, "chunk layer attached under master authority")
		}
		h.attachMu.Unlock()
		switch {
		case err == nil:
			ended = fmt.Sprintf("attached after %d attempt(s)", attempts)
			return
		case errors.Is(err, errProviderClosed):
			ended = "provider closed"
			return
		case errors.Is(err, storage.ErrChunkLayerDetached), errors.Is(err, layout.ErrDetached):
			// INV-WS-STARTUP-RETRY-001: an assigned sealed incarnation stays
			// non-serving for exact seal replay; restarting cannot unseal it.
			retained = true
			ended = "sealed assignment, retained for replay"
			h.backend.SetOperational(false, "sealed assignment; replay only")
			return
		case errors.Is(err, storage.ErrChunkLayerFenced):
			ended = "fenced, not serving"
			log.Printf("durable: chunk layer for volume=%s: %v (not serving)", volumeID, err)
			if errors.Is(err, ErrChunkStaleLocalRoot) && !errors.Is(err, errChunkForeignClaim) {
				retained = true
				h.attachMu.Lock()
				if p.current(h, gen) && h.chunk == nil {
					h.backend.SetOperational(false, "chunk layer attach refused: "+err.Error())
				}
				h.attachMu.Unlock()
			} else {
				p.endChunkStartup(h, gen, err)
			}
			return
		case finalLayoutStartRefusal(err):
			ended = "layout Start refused, not serving"
			log.Printf("durable: chunk layer for volume=%s: %v (final refusal)", volumeID, err)
			h.attachMu.Lock()
			if p.current(h, gen) && h.chunk == nil {
				h.backend.SetOperational(false, "chunk layer attach refused: "+err.Error())
				p.endChunkStartup(h, gen, err)
			}
			h.attachMu.Unlock()
			return
		case errors.Is(err, errChunkNoAuthority):
			log.Printf("durable: chunk layer attach for volume=%s: authority lost before attempt %d (projection lacks %s); waiting",
				volumeID, attempts, chunkAuthorityGap(p.view.Projection(), volumeID))
			continue
		}
		log.Printf("durable: chunk layer attach for volume=%s: %v (retrying)", volumeID, err)
		// A granted attach that keeps failing stays inside the bound: it
		// must not hold the lease while never serving.
		if gaveUp() {
			expired, ended = true, "master wait ended while the attach kept failing"
			return
		}
		select {
		case <-waitCtx.Done():
			ended = "provider closed during the retry backoff"
			if errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
				ended = "deadline during the retry backoff"
			}
			return
		case <-time.After(chunkAttachRetry):
		}
	}
}

// attachChunk attaches the chunk layer once, under the projection's
// master authority, then retires the fresh marker. The caller holds
// h.attachMu and is registered with Close. ctx bounds the attach's remote
// calls (with provider Close); it does not bound the attached layer.
func (p *DurableProvider) attachChunk(ctx context.Context, volumeID string, h *volHandle) error {
	p.mu.Lock()
	layer := h.chunk
	if layer == nil {
		layer = h.chunkPending
	}
	p.mu.Unlock()
	if layer == nil {
		var err error
		if layer, err = p.newChunkLayer(ctx, volumeID, h); err != nil {
			return err
		}
		p.mu.Lock()
		if p.closed {
			// The store owns this unpublished layer and closes it after
			// the admitted attach settles.
			p.mu.Unlock()
			return errProviderClosed
		}
		h.chunkPending = layer
		p.mu.Unlock()
	}
	// The owner commit is serialized with a later BASE begin. The callback
	// does marker I/O only: no store/layer reentry while installMu is held.
	commit := func() error { return nil }
	if h.fresh {
		if hook := p.testBeforeChunkFreshRetire; hook != nil {
			if err := hook(); err != nil {
				return err
			}
		}
	}
	if ws, ok := h.storage.(*storage.WALStore); ok {
		if err := ws.CommitChunkAttachV3(commit); err != nil {
			return err
		}
	} else if err := commit(); err != nil {
		return err
	}
	ws := h.storage.(*storage.WALStore)
	id, _, _ := ws.LayoutIdentity()
	if err := clearLocalFresh(ws, id); err != nil {
		return err
	}
	// RULE-FRESH-KNOWN-ZERO order: the marker is retired (above), THEN the
	// marking is made durable, THEN the volume serves (after this attach).
	if h.fresh {
		if hook := p.testAfterChunkFreshRetire; hook != nil {
			if err := hook(); err != nil {
				return err
			}
		}
	}
	if kz, ok := layer.(interface{ ApplyFreshKnownZero() }); ok {
		kz.ApplyFreshKnownZero()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return errProviderClosed
	}
	h.fresh = false
	if h.chunk == nil {
		// No explicit operation can resolve the layer, and no scheduler
		// can publish, until marker retirement is durably committed.
		h.chunk = layer
		h.chunkPending = nil
		// Guest admission reads the layer's fence AND the bound binding's own
		// loss (a loss the background settler alone saw stops guest writes
		// at once, with no notification in between).
		lost := h.bindingLost
		h.backend.mu.Lock()
		h.backend.chunkFenced = func() bool { return layer.Fenced() || (lost != nil && lost() != nil) }
		h.backend.mu.Unlock()
		p.startChunkLoop(volumeID, h, layer)
		p.inflight.Add(1) // under p.mu with closed false: Close joins the watcher
		go p.watchChunkFence(volumeID, h, layer)
	}
	return nil
}

// startChunkLoop starts the periodic cuts of an attached layer, if configured
// and not already running. The caller holds h.attachMu and p.mu.
func (p *DurableProvider) startChunkLoop(volumeID string, h *volHandle, layer storage.ChunkLayer) {
	snapshotsOn := p.cfg.ChunkSnapshotPeriod > 0 && p.cfg.ChunkScheduledSnapshot != nil
	timer, _ := p.cutTimerFor(h.born)
	if (!p.automaticCuts(timer) && (p.cfg.ChunkMaintenanceInterval <= 0 || p.cfg.ChunkMaintenance == nil) && !snapshotsOn) || h.chunkStop != nil {
		return
	}
	loopCtx, cancel := context.WithCancel(context.Background())
	h.chunkStop, h.chunkDone = cancel, make(chan struct{})
	// A re-armed loop (for example after a refused detach) keeps the
	// volume's schedule: its slots, retries and history.
	if !snapshotsOn {
		h.snapshots = nil
	} else if h.snapshots == nil {
		h.snapshots = &snapshotSlot{s: newSnapshotSchedule(volumeID, p.cfg.ChunkSnapshotPeriod, time.Now()), dueNow: make(chan struct{}, 1)}
	}
	if !p.automaticCuts(timer) {
		h.cutWait = nil
	} else if h.cutWait == nil {
		h.cutWait = &cutWaitSlot{}
	}
	if p.cfg.ChunkMaintenanceInterval <= 0 || p.cfg.ChunkMaintenance == nil {
		h.maintKick = nil
		h.maintenance = nil
	} else if h.maintKick == nil {
		h.maintKick = make(chan struct{}, 1)
		if h.maintenance == nil {
			h.maintenance = &maintenanceSlot{}
		}
	}
	lin := h.chunkLineage
	current := func() bool { return p.maintenanceCurrent(volumeID, h, layer, lin) }
	// THE LOOP's ARM: taken here, at the opening's end, before the worker exists. The first maintenance due is
	// counted from it, however late the worker runs.
	armed := time.Now()
	go p.chunkBackground(loopCtx, cancel, volumeID, layer, h.chunkDone, current, h.snapshots, h.cutWait, h.maintKick, h.born, armed)
}

func (p *DurableProvider) newChunkLayer(ctx context.Context, volumeID string, h *volHandle) (storage.ChunkLayer, error) {
	// Close cancels local takeover cooling as well as each bound remote RPC.
	ctx, cancelAttach := context.WithCancel(ctx)
	stopClose := context.AfterFunc(p.closeCtx, cancelAttach)
	defer func() { stopClose(); cancelAttach() }()
	ws, ok := h.storage.(*storage.WALStore)
	if !ok {
		return nil, fmt.Errorf("durable: %s storage is %T, not a walstore", ImplWALStoreChunk, h.storage)
	}
	proj := p.view.Projection()
	fromRecord := false
	p.mu.Lock()
	openAt, restore := h.openAt, h.restore
	p.mu.Unlock()
	if openAt != nil {
		// No master: the record decides, through the exact version's claim
		// (or this copy's restart); the line is latched from the opening.
		proj = frontend.Projection{VolumeID: volumeID, ReplicaID: proj.ReplicaID, EndpointVersion: recordBoundEndpointVersion, Healthy: true}
		fromRecord = true
	} else if !chunkAuthority(proj, volumeID) {
		// The birth decides the path: a volume born before 1.2 starts only with
		// the master's projection (the authority wait); no start on its record.
		return nil, errChunkNoAuthority
	}
	if check := p.cfg.ChunkAttachCheck; check != nil {
		g := ChunkGeometry{NumBlocks: uint64(ws.NumBlocks()), BlockSize: uint32(ws.BlockSize()), ChunkBlocks: p.cfg.ChunkBlocks, FormatLevel: attachFormatLevel(proj.FormatLevel)}
		cctx, cancel := context.WithTimeout(ctx, chunkAttachTimeout)
		stop := context.AfterFunc(p.closeCtx, cancel)
		err := check(cctx, volumeID, g)
		stop()
		cancel()
		if err != nil {
			return nil, fmt.Errorf("durable: chunk attach check for %s: %w", volumeID, err)
		}
	}
	lin := chunkLineage{volumeID: proj.VolumeID, replicaID: proj.ReplicaID, epoch: proj.Epoch, endpoint: proj.EndpointVersion}
	holder := p.chunkHolder(proj)
	var inner storage.ChunkRemote
	var layoutHead layout.Head
	var cleanStop *storage.ChunkCleanStop
	var err error
	st, e := p.cfg.ChunkLayoutHeadFor(volumeID)
	if e != nil {
		return nil, e
	}
	sctx, scancel := context.WithTimeout(ctx, chunkAttachTimeout)
	if openAt != nil {
		if restore != nil {
			layoutHead, err = startLayoutRestore(sctx, ws, st, h, holder, p.cfg.ChunkEndpoint, *restore)
		} else {
			layoutHead, err = startLayoutAt(sctx, ws, st, h, holder, p.cfg.ChunkEndpoint, *openAt)
		}
		if err == nil {
			proj.Epoch = layoutHead.Epoch
			lin = chunkLineage{volumeID: proj.VolumeID, replicaID: proj.ReplicaID, epoch: proj.Epoch, endpoint: proj.EndpointVersion}
		}
	} else {
		layoutHead, cleanStop, err = startLayoutRoot(sctx, ws, st, layout.HolderID{Epoch: proj.Epoch, Holder: holder, Endpoint: p.cfg.ChunkEndpoint}, attachFormatLevel(proj.FormatLevel))
	}
	scancel()
	if err != nil {
		return nil, err
	}
	// The kind of the record, fixed for this open: a record that carries a
	// birth is named and binds the process; one without a birth is a
	// master-leased volume's, whose lease stays its stop (no record binding).
	named := layoutHead.CarriesBirth()
	if named != fromRecord {
		return nil, fmt.Errorf("durable: %s: the record's kind (named %t) is not the opening's (from the record %t)", volumeID, named, fromRecord)
	}
	// Only now: this process's own claim or restart write was accepted on the
	// record's line: a named volume's process is bound by its record.
	line := proj
	if named {
		p.record.bound.Store(&line)
	}
	if fromRecord {
		// The frontends start only once the backend admits I/O, so the
		// record's line latches the backend's identity here (no assignment).
		h.backend.SetIdentity(frontend.Identity{VolumeID: line.VolumeID, ReplicaID: line.ReplicaID,
			Epoch: line.Epoch, EndpointVersion: line.EndpointVersion})
	}
	me := layout.HolderID{Epoch: layoutHead.Epoch, Holder: layoutHead.Holder, ClaimID: layoutHead.ClaimID}
	p.mu.Lock()
	if h.layoutHolder == me {
		inner = h.layoutRemote
	}
	p.mu.Unlock()
	if inner == nil {
		inner, err = p.cfg.ChunkLayoutRemoteFor(volumeID, me)
	}
	if err == nil {
		capabilities, ok := inner.(layoutRemoteCapabilities)
		if !ok || !capabilities.BoundsHeadStep() {
			return nil, errChunkRemoteCapabilities
		}
		// Its HEAD writes follow the holder's live format level, so a level
		// adopted at a lease renewal reaches the next cut with no restart.
		if src, ok := inner.(interface{ SetFormatLevelSource(func() uint8) }); ok {
			src.SetFormatLevelSource(p.liveFormatLevel)
		}
		p.mu.Lock()
		h.layoutHolder, h.layoutHead, h.layoutRemote = me, st, inner
		h.born = named
		p.mu.Unlock()
		// Block 1.2 rule 1: a named volume's HEAD writes are conditional on
		// the generation its own last accepted write produced, never a re-read.
		// A volume without a name keeps the public line's writer: a refused
		// HEAD write there proves no other holder (an older master or command
		// may write its live record), so it binds nothing.
		if named {
			if bh, ok := inner.(interface {
				BindHeadLost(layout.Head) (func() <-chan struct{}, func() error)
			}); ok {
				p.mu.Lock()
				if h.unbindHead != nil {
					h.unbindHead()
				}
				h.unbindHead, h.bindingLost = bh.BindHeadLost(layoutHead)
				p.mu.Unlock()
			} else if bh, ok := inner.(interface{ BindHead(layout.Head) func() }); ok {
				p.mu.Lock()
				if h.unbindHead != nil {
					h.unbindHead()
				}
				release := bh.BindHead(layoutHead)
				h.unbindHead = func() <-chan struct{} {
					release()
					done := make(chan struct{})
					close(done)
					return done
				}
				h.bindingLost = nil
				p.mu.Unlock()
			}
		}
	}
	if err != nil {
		return nil, fmt.Errorf("durable: chunk remote for %s: %w", volumeID, err)
	}
	bound := &closeBoundRemote{ChunkRemote: inner, done: p.closeCtx}
	if pace, ok := p.cfg.ChunkBudget.(interface {
		WaitUpload(context.Context, int) error
	}); ok {
		bound.waitUpload = pace.WaitUpload
	}
	report := p.attachProgress() // one attempt's: the layer's local work and the manifest read's segments
	bound.setAttach(ctx, report) // the attach's calls also end with the caller's ctx
	defer bound.setAttach(nil, nil)
	keyer, ok := inner.(storage.ChunkKeyer)
	if !ok {
		return nil, errors.New("durable: layout remote lacks content keys")
	}
	var remote storage.ChunkRemote = &layoutBoundRemote{closeBoundRemote: bound, keyer: keyer}
	_, born := layoutHead.Birth()
	spillLimit, spillUnlimited, _ := p.cowSpillFor(born)
	cfg := storage.ChunkLayerConfig{
		VolumeID:            volumeID,
		OnPublishSettled:    p.publishSettledHook(volumeID),
		ChunkBlocks:         p.cfg.ChunkBlocks,
		RestoreChunkBytes:   uint64(ws.BlockSize()) * uint64(p.cfg.ChunkBlocks),
		HeadCoolingWindow:   p.cfg.ChunkHeadCoolingWindow,
		Epoch:               lin.epoch,
		Holder:              holder,
		FreshFromHead:       h.fresh,
		FormatLevel:         attachFormatLevel(proj.FormatLevel),
		NamedVolume:         born,
		CleanStop:           cleanStop,
		CreatedThisStart:    h.fresh && h.createdThisStart,
		ReadMissTimeout:     p.cfg.ChunkReadMissTimeout,
		HydrationWorkers:    p.cfg.ChunkHydrationWorkers,
		AttachProgress:      report,
		HydrationQueueDepth: p.cfg.ChunkHydrationQueueDepth,
		UploadConcurrency:   p.cfg.ChunkUploadConcurrency,
		PayloadMemoryBudget: p.cfg.ChunkPayloadMemoryBudget,
		Budget:              p.cfg.ChunkBudget,
		COWSpillLimit:       spillLimit,
		COWSpillUnlimited:   spillUnlimited,
		COWSpillFree:        spillFree(p.cfg.StorageRoot),
		CaptureAllowed: func(ctx context.Context) error {
			if err := captureGuard(ctx); err != nil {
				return err
			}
			cur, err := p.projectionWithin(ctx)
			if err != nil {
				return err
			}
			if !cur.Healthy || cur.VolumeID != volumeID || lin.volumeID != volumeID {
				return fmt.Errorf("%w: volume %s is not a healthy primary here", ErrChunkNotPrimary, volumeID)
			}
			if cur.ReplicaID != lin.replicaID || cur.Epoch != lin.epoch || cur.EndpointVersion != lin.endpoint {
				return fmt.Errorf("%w: volume %s lineage moved from replica %q epoch %d endpoint %d to replica %q epoch %d endpoint %d",
					ErrChunkEpochStale, volumeID, lin.replicaID, lin.epoch, lin.endpoint, cur.ReplicaID, cur.Epoch, cur.EndpointVersion)
			}
			return nil
		},
	}
	if p.cfg.ChunkLayoutHeadFor != nil && openAt == nil { // OpenAt seeded before its claim; never reseed
		// The kernel already claimed and validated this root. Seed only a fresh
		// root; an existing root keeps its acknowledged WAL and synced position.
		path, err := canStartFrom(ws, h.fresh, layoutHead)
		if err != nil {
			return nil, err
		}
		switch path {
		case startAttachBase:
			cfg.FreshFromHead = false
		case startSeed:
			if err := h.backend.seedAndRebase(func() error { return ws.SeedChunkFrontier(layoutHead.Position) }); err != nil {
				return nil, err
			}
		}
	}
	layer, err := storage.AttachChunkLayer(ws, remote, cfg)
	if err == nil {
		h.chunkLineage = lin
		// Start already read and validated HEAD. Seed only a new schedule;
		// a re-armed worker keeps its retry state and successful attempts.
		p.mu.Lock()
		if h.snapshots == nil && p.cfg.ChunkSnapshotPeriod > 0 && p.cfg.ChunkScheduledSnapshot != nil {
			h.snapshots = &snapshotSlot{s: snapshotScheduleFromHead(volumeID, p.cfg.ChunkSnapshotPeriod, time.Now(), layoutHead), dueNow: make(chan struct{}, 1)}
		}
		p.mu.Unlock()
	}
	return layer, err
}

// attachProgress reports one attach attempt's completed local work to the
// host's recovery progress callback as RecoveryAttach. Each attempt counts
// from zero: a retry that redoes the same work reports nothing new to the
// host's high-water mark, so an attach that keeps failing never renews the
// inactivity window. nil without a callback.
func (p *DurableProvider) attachProgress() func(uint64) {
	report := p.cfg.RecoveryProgress
	if report == nil {
		return nil
	}
	var done atomic.Uint64 // one attempt's
	return func(n uint64) { report(storage.RecoveryAttach, done.Add(n)) }
}

// Layout adapters must keep the object's check outside the HEAD step and
// provide an identity-only read. Wrapping must not manufacture these features.
type layoutRemoteCapabilities interface {
	storage.ChunkCommitChecker
	storage.ChunkHeadStepBounder
	storage.ChunkHeadRootReader
}

// closeBoundRemote ends every remote call when the provider closes, so a
// shutdown never waits on the remote for an attach or a cut. While an
// attach runs, its calls also end with the attach caller's context.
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

// SetHeadFormat forwards the attaching layer's HEAD format to the remote it
// wraps (storage.ChunkHeadFormatter) and reports whether that remote took
// it: over a remote without the HEAD format it answers false, so a v1.1
// attach refuses instead of upgrading behind a remote that writes v1.0.
func (r *closeBoundRemote) SetHeadFormat(v11 bool, level uint8) bool {
	f, ok := r.ChunkRemote.(storage.ChunkHeadFormatter)
	return ok && f.SetHeadFormat(v11, level)
}

// HeadV11 forwards the wrapped remote's answer; a remote that cannot tell
// reports a v1.0 HEAD (the attach then refuses rather than guess).
func (r *closeBoundRemote) HeadV11() bool {
	f, ok := r.ChunkRemote.(storage.ChunkHeadFormatter)
	return ok && f.HeadV11()
}

type closeBoundRemote struct {
	storage.ChunkRemote
	done       context.Context
	waitUpload func(context.Context, int) error

	mu         sync.Mutex
	attach     context.Context
	attachDone func(uint64) // the attempt's progress, for the manifest read's segments
}

func (r *closeBoundRemote) setAttach(ctx context.Context, done func(uint64)) {
	r.mu.Lock()
	r.attach, r.attachDone = ctx, done
	r.mu.Unlock()
}

// bindManifest binds a whole-manifest read (GetHead): during an attach it
// carries the per-fetch rule (each root or segment fetch bounded by
// chunkAttachTimeout on its own, each completed segment reported) instead
// of one bound around the read, whose fetch count grows with the volume.
func (r *closeBoundRemote) bindManifest(ctx context.Context) (context.Context, func()) {
	r.mu.Lock()
	attach, done := r.attach, r.attachDone
	r.mu.Unlock()
	if attach == nil {
		return r.bind(ctx)
	}
	c, cancel := context.WithCancel(storage.WithAttachFetch(ctx, storage.AttachFetch{Bound: chunkAttachTimeout, Done: done}))
	stops := []func() bool{context.AfterFunc(r.done, cancel), context.AfterFunc(attach, cancel)}
	if r.done.Err() != nil || attach.Err() != nil {
		cancel()
	}
	return c, func() {
		for _, stop := range stops {
			stop()
		}
		cancel()
	}
}

func (r *closeBoundRemote) bind(ctx context.Context) (context.Context, func()) {
	r.mu.Lock()
	attach := r.attach
	r.mu.Unlock()
	c, cancel := context.WithCancel(ctx)
	if attach != nil {
		// An attach's remote call is bounded on its own, not by the attempt.
		c, cancel = context.WithTimeout(ctx, chunkAttachTimeout)
	}
	stops := []func() bool{context.AfterFunc(r.done, cancel)}
	if attach != nil {
		stops = append(stops, context.AfterFunc(attach, cancel))
	}
	// AfterFunc runs its function in a new goroutine; a context that has
	// already ended must cancel before the call starts, not after it.
	if r.done.Err() != nil || (attach != nil && attach.Err() != nil) {
		cancel()
	}
	return c, func() {
		for _, stop := range stops {
			stop()
		}
		cancel()
	}
}

// pacedPutter is a remote that paces only the bytes it sends.
type pacedPutter interface {
	PutPaced(ctx context.Context, key string, data []byte, beforeSend func(context.Context, int) error) error
}

// Put paces the upload through the host limiter: on a remote that knows
// whether it sends the bytes, only a send is paced; otherwise every put is.
func (r *closeBoundRemote) Put(ctx context.Context, key string, data []byte) error {
	c, end := r.bind(ctx)
	defer end()
	if r.waitUpload == nil {
		return r.ChunkRemote.Put(c, key, data)
	}
	wait := func(ctx context.Context, n int) error {
		if err := r.waitUpload(ctx, n); err != nil {
			return fmt.Errorf("hostlimit: upload pacing before put %s: %w", key, err)
		}
		return nil
	}
	if p, ok := r.ChunkRemote.(pacedPutter); ok {
		return p.PutPaced(c, key, data, wait)
	}
	if err := wait(c, len(data)); err != nil {
		return err
	}
	return r.ChunkRemote.Put(c, key, data)
}

func (r *closeBoundRemote) Get(ctx context.Context, key string) ([]byte, error) {
	c, end := r.bind(ctx)
	defer end()
	return r.ChunkRemote.Get(c, key)
}

func (r *closeBoundRemote) GetHead(ctx context.Context) (storage.ChunkHead, error) {
	c, end := r.bindManifest(ctx)
	defer end()
	return r.ChunkRemote.GetHead(c)
}

// EachSegment forwards HEAD's read one segment at a time
// (storage.ChunkSegmentReader) with GetHead's binding. A remote without it
// is read whole and handed over as one segment.
func (r *closeBoundRemote) EachSegment(ctx context.Context, fn func(first, end uint64, refs map[uint64]storage.ChunkRef) error) (storage.ChunkHead, error) {
	c, end := r.bindManifest(ctx)
	defer end()
	if sr, ok := r.ChunkRemote.(storage.ChunkSegmentReader); ok {
		return sr.EachSegment(c, fn)
	}
	h, err := r.ChunkRemote.GetHead(c)
	if err != nil {
		return storage.ChunkHead{}, err
	}
	if len(h.Chunks) > 0 {
		if err := fn(0, math.MaxUint64, h.Chunks); err != nil {
			return storage.ChunkHead{}, err
		}
	}
	h.Chunks = nil
	return h, nil
}

func (r *closeBoundRemote) GetHeadRoot(ctx context.Context) (storage.ChunkHead, error) {
	c, end := r.bindManifest(ctx)
	defer end()
	if reader, ok := r.ChunkRemote.(storage.ChunkHeadRootReader); ok {
		return reader.GetHeadRoot(c)
	}
	return storage.ChunkHead{}, fmt.Errorf("%w: GetHeadRoot unavailable", errChunkRemoteCapabilities)
}

func (r *closeBoundRemote) CASHead(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead) (uint64, error) {
	c, end := r.bind(ctx)
	defer end()
	return r.ChunkRemote.CASHead(c, expected, next)
}

// CheckCommit forwards the commit's object check (storage.ChunkCommitChecker)
// with the same binding as CASHead. A remote without it refuses; the
// wrapper must never manufacture a successful object check.
func (r *closeBoundRemote) CheckCommit(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead) error {
	c, end := r.bind(ctx)
	defer end()
	if checker, ok := r.ChunkRemote.(storage.ChunkCommitChecker); ok {
		return checker.CheckCommit(c, expected, next)
	}
	return fmt.Errorf("%w: CheckCommit unavailable", errChunkRemoteCapabilities)
}

// CASHeadDelta forwards the commit by change with the same binding as
// CASHead.
func (r *closeBoundRemote) CASHeadDelta(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead, changes map[uint64]*storage.ChunkRef) (uint64, error) {
	c, end := r.bind(ctx)
	defer end()
	return r.ChunkRemote.CASHeadDelta(c, expected, next, changes)
}

// CheckCommitDelta forwards the object check of a commit by change with the
// same binding as CheckCommit; a remote without it refuses.
func (r *closeBoundRemote) CheckCommitDelta(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead, changes map[uint64]*storage.ChunkRef) error {
	c, end := r.bind(ctx)
	defer end()
	if checker, ok := r.ChunkRemote.(storage.ChunkCommitChecker); ok {
		return checker.CheckCommitDelta(c, expected, next, changes)
	}
	return fmt.Errorf("%w: CheckCommitDelta unavailable", errChunkRemoteCapabilities)
}

// BoundsHeadStep forwards whether the wrapped remote bounds its own HEAD
// step (storage.ChunkHeadStepBounder); a remote without it does not.
func (r *closeBoundRemote) BoundsHeadStep() bool {
	b, ok := r.ChunkRemote.(storage.ChunkHeadStepBounder)
	return ok && b.BoundsHeadStep()
}

func (r *closeBoundRemote) Delete(ctx context.Context, key string) error {
	c, end := r.bind(ctx)
	defer end()
	return r.ChunkRemote.Delete(c, key)
}

func (r *closeBoundRemote) Begin(ctx context.Context) (string, error) {
	c, end := r.bind(ctx)
	defer end()
	return r.ChunkRemote.Begin(c)
}

// Abort never blocks; it is passed through even after Close (a cut left
// open is rolled back at the next HEAD read).
func (r *closeBoundRemote) Abort() { r.ChunkRemote.Abort() }

// ObjectSendsIssued forwards the wrapped remote's own object creates (the
// layer's send evidence); 0 for a remote that creates none.
func (r *closeBoundRemote) ObjectSendsIssued() uint64 {
	if s, ok := r.ChunkRemote.(storage.ChunkObjectSends); ok {
		return s.ObjectSendsIssued()
	}
	return 0
}

// Cut scheduler constants (B9 W3 ruling).
const (
	chunkSchedulePoll      = 100 * time.Millisecond
	chunkCutMinSpacing     = time.Second
	chunkCutBackoffMin     = time.Second
	chunkCutBackoffMax     = 30 * time.Second
	chunkZeroProgressLimit = 3 // yield an unfinished session to cleaning after this many stalled attempts
	// chunkLocalRoomRetry: after a local_room abort with no timer (T = 0)
	// and a level (x > 0), the next automatic attempt waits this long (the
	// named volume's default T).
	chunkLocalRoomRetry = NamedCutTimerDefault
	// A timer T longer than these does not lengthen the first due time after
	// a start (startCutWithin) or the wait after a failed attempt that sent
	// objects or found no local room (maxFailedSendWait).
	startCutWithin      = NamedCutTimerDefault
	firstFailedSendWait = 10 * time.Minute
	maxFailedSendWait   = time.Hour
)

// cutPolicy decides when an automatic cut is due. The remote holds
// snapshots, not live data: cuts are published at Snapshot, Detach/stop
// and explicit Cut, and automatically by the configured timer and level:
//   - the timer fires once interval has passed since the last successful
//     cut of any kind (explicit Cut, Snapshot and Detach included); zero
//     disables it;
//   - the level: an automatic cut is also due once the log distance
//     (HeadLSN - RemoteLSN, the blocks written after the barrier of the
//     last committed cut) reaches distance blocks, the local head is not
//     below RemoteLSN and no cut is running; zero disables it. A guest
//     write never waits for a cut;
//   - the dirty-chunk count never triggers a cut;
//   - automatic cuts are at least minSpacing apart (explicit ones are not
//     subject to it);
//   - the first timer cut after a start is due within min(T, 5 min): a start
//     does not know how old the last cut is;
//   - after an unsuccessful sending attempt (a failure or a yield that
//     sent any object), neither the periodic/distance loop nor the
//     scheduled snapshot loop retries before 10, then 20, 40 and
//     60 min, never longer than T (failedSendWait; 5 min when T = 0; any
//     successful cut ends the count), in the same live process. This bounds attempts, not
//     bytes, successes, operator cuts or starts; the T = 0 dirty-start
//     maintenance kick is outside these loops. A failed cut that sent nothing resets nothing and
//     is retried after a backoff doubling from backoffMin to backoffMax; any later successful cut (a
//     no-op cut and an explicit cut included) clears the backoff and
//     restarts the timer;
//   - an automatic cut refused because every host slot is held ran
//     nothing: it is retried at the next poll, with no backoff and no
//     minimum spacing, holding its host ticket so that waiting cuts are
//     admitted in due order; the wait lasts until a cut succeeds;
//   - a failed attempt with a SAVE cause anywhere in its error (the save
//     budget, the saver slot, the host COW budget) that sent nothing keeps
//     the backoff; one that sent objects waits as any other.
//   - a local_room abort (the side file would take the free-space reserve)
//     retries after failedSendWait too: each attempt stages the dirty set
//     again.
type cutPolicy struct {
	interval, minSpacing, backoffMin, backoffMax time.Duration
	distance                                     uint64 // level threshold in blocks; 0: off
}

// automaticCuts: the one decision whether a volume has automatic cuts
// (the timer T, as cutTimerFor gives it, or the level), read by every
// site that starts or waits on them.
func (p *DurableProvider) automaticCuts(timer time.Duration) bool {
	return timer > 0 || p.cfg.ChunkCutDistanceBytes > 0
}

// NamedCutTimerDefault is a named (born) volume's cut timer T when none is
// set: the working value until the cost of a cut is measured.
const NamedCutTimerDefault = 5 * time.Minute

// Where a volume's cut timer came from (ChunkStatus.CutTimerSource).
const (
	CutTimerFromFlag     = "flag"
	CutTimerFromLimit    = "unsaved-limit"
	CutTimerNamedDefault = "named-default"
	CutTimerDefault      = "default"
)

// cutTimerFor is the one place that decides a volume's cut timer T and
// its source: an unsaved limit gives its own (timerForLimit); a set interval
// holds for every volume (0 explicitly set:
// off, named volumes included); otherwise a named (born) volume gets
// NamedCutTimerDefault and any other volume (the released line's) none.
func (p *DurableProvider) cutTimerFor(born bool) (time.Duration, string) {
	switch {
	case p.cfg.ChunkUnsavedLimit > 0:
		return timerForLimit(p.cfg.ChunkUnsavedLimit), CutTimerFromLimit
	case p.cfg.ChunkCaptureIntervalSet || p.cfg.ChunkCaptureInterval != 0:
		return p.cfg.ChunkCaptureInterval, CutTimerFromFlag
	case born:
		return NamedCutTimerDefault, CutTimerNamedDefault
	default:
		return 0, CutTimerDefault
	}
}

// cowSpillFor is the one place that decides a volume's cut side-file
// ceiling: a set limit holds for every volume; otherwise a named (born)
// volume has none (each cut's room is the free-space probe alone) and any
// other volume (the released line's) the configured value (0: the storage
// default, 1 GiB). The host limiter's per-slot copy-on-write bytes, when
// the limiter is on, are a separate bound and stay as configured.
func (p *DurableProvider) cowSpillFor(born bool) (limit int64, unlimited bool, source string) {
	switch {
	case p.cfg.ChunkCOWSpillLimitSet:
		return p.cfg.ChunkCOWSpillLimit, false, CutTimerFromFlag
	case born:
		return 0, true, CutTimerNamedDefault
	default:
		return p.cfg.ChunkCOWSpillLimit, false, CutTimerDefault
	}
}

// cutTimer is cutTimerFor for an open volume; it takes p.mu.
func (p *DurableProvider) cutTimer(volumeID string) time.Duration {
	p.mu.Lock()
	h := p.volumes[volumeID]
	born := h != nil && h.born
	p.mu.Unlock()
	timer, _ := p.cutTimerFor(born)
	return timer
}

// cutDistanceBlocks is the level threshold x in blocks: a distance of
// 1 + (x - 1) / block bytes blocks (any write reaches 1 block); 0: off.
func cutDistanceBlocks(x int64, blockSize int) uint64 {
	if x <= 0 || blockSize <= 0 {
		return 0
	}
	return 1 + uint64(x-1)/uint64(blockSize)
}

// cutLevelReader is what the level reads of a layer: two cheap getters and
// whether a cut runs, with no Stats() call.
type cutLevelReader interface {
	HeadLSN() uint64
	RemoteLSN() uint64
	CutRunning() bool
}

// layerBlockSize is the layer's block size, 0 when it does not say.
func layerBlockSize(layer storage.ChunkLayer) int {
	if b, ok := layer.(interface{ BlockSize() int }); ok {
		return b.BlockSize()
	}
	return 0
}

// levelReached samples the distance: H >= P and H - P >= distance, no cut
// running. H < P only on a fresh copy before its seed: never a level.
func (pol cutPolicy) levelReached(layer storage.ChunkLayer) bool {
	lv, ok := layer.(cutLevelReader)
	if pol.distance == 0 || !ok || lv.CutRunning() {
		return false
	}
	h, p := lv.HeadLSN(), lv.RemoteLSN()
	return h >= p && h-p >= pol.distance
}

// cutSchedule runs on in-process monotonic time: every time in it is a
// time.Now() reading of this process (or derived from one), never the
// layer's persisted LastCutNs, so wall-clock steps move nothing and a
// restart starts a fresh schedule. The layer's CutSeq identifies the
// latest cut: a value not seen before is a new successful cut.
type cutSchedule struct {
	lastSuccess   time.Time // last successful cut of any kind, as observed here
	lastAuto      time.Time // start of the last automatic cut
	failedAt      time.Time // end of the last failed automatic cut
	retryAt       time.Time // a failed automatic cut's backoff ends here
	backoff       time.Duration
	firstDue      time.Time // startup phase only; never a fabricated success
	seenSeq       uint64    // the layer's CutSeq last taken in
	failedSeenSeq uint64    // the layer's CutSeq when the last automatic cut failed
	slotWaitSince time.Time // first refusal for held host slots since the last success; zero when not waiting
	slotWaits     uint64    // automatic cuts refused for held host slots
	yields        uint64    // automatic cut attempts that yielded their slot to a waiting cut
	failedSends   int       // failed attempts since the last success that wait failedSendWait
}

// observe takes in, at now, the latest cut the layer reports (any
// trigger): a CutSeq not seen before is a success at now. A cut other
// than the one the last failure saw makes that failure's backoff obsolete.
func (s cutSchedule) observe(seq uint64, now time.Time) cutSchedule {
	if seq == 0 || seq == s.seenSeq {
		return s
	}
	s.seenSeq = seq
	if now.After(s.lastSuccess) {
		s.lastSuccess = now
	}
	s.firstDue = time.Time{}
	if !s.slotWaitSince.IsZero() {
		s.retryAt = time.Time{} // the slot retry is moot: a cut succeeded
	}
	s.slotWaitSince = time.Time{}
	if !s.failedAt.IsZero() && seq != s.failedSeenSeq {
		s.backoff, s.retryAt, s.failedAt = 0, time.Time{}, time.Time{}
	}
	s.failedSends = 0
	return s
}

// due reports whether an automatic cut is due at now, and why. Nothing is
// due while the layer reconciles its dirty set: no HEAD moves until then,
// and the skipped tick is not a failure (no backoff).
func (pol cutPolicy) due(s cutSchedule, now time.Time, reconciling, level bool) (string, bool) {
	if reconciling || now.Before(s.retryAt) {
		return "", false
	}
	if !s.lastAuto.IsZero() && now.Sub(s.lastAuto) < pol.minSpacing {
		return "", false
	}
	deadline := s.lastSuccess.Add(pol.interval)
	if !s.firstDue.IsZero() {
		deadline = s.firstDue
	}
	if pol.interval > 0 && !now.Before(deadline) {
		return storage.CutReasonPeriodic, true
	}
	if level {
		return storage.CutReasonLevel, true
	}
	return "", false
}

// after records the outcome of an automatic cut started at start, with
// the layer's CutSeq read after it.
func (pol cutPolicy) after(s cutSchedule, start, end time.Time, err error, seq uint64) cutSchedule {
	if errors.Is(err, storage.ErrCutYielded) {
		// Not a failure: the slot went to a waiting cut; try again at the
		// next poll (on a ticket at the back of the queue).
		s.yields++
		s.retryAt = end
		return s
	}
	if errors.Is(err, hostlimit.ErrSlotsHeld) {
		s.slotWaits++
		if s.slotWaitSince.IsZero() {
			s.slotWaitSince = start
		}
		s.retryAt = end
		return s
	}
	s.lastAuto = start
	if err == nil {
		s.seenSeq = seq
		s.firstDue = time.Time{}
		s.slotWaitSince = time.Time{}
		s.backoff, s.retryAt, s.failedAt, s.failedSends = 0, time.Time{}, time.Time{}, 0
		if end.After(s.lastSuccess) {
			s.lastSuccess = end
		}
		return s
	}
	if errors.Is(err, storage.ErrCutLocalRoom) {
		// Each attempt stages the dirty set again before it meets the
		// reserve: the retry waits as after a failed send, not the doubling
		// backoff.
		s.failedSends++
		wait := failedSendWait(pol.interval, s.failedSends)
		s.backoff, s.failedAt, s.retryAt, s.failedSeenSeq = wait, end, end.Add(wait), seq
		return s
	}
	switch {
	case s.backoff == 0:
		s.backoff = pol.backoffMin
	case s.backoff*2 > pol.backoffMax:
		s.backoff = pol.backoffMax
	default:
		s.backoff *= 2
	}
	s.failedAt, s.retryAt, s.failedSeenSeq = end, end.Add(s.backoff), seq
	return s
}

// afterStaging: a failed attempt that sent any object (sent > 0: the PUTs it
// issued, a lost reply included) waits failedSendWait before the next,
// whatever its cause: nothing it sent is reused. An attempt that sent nothing
// keeps the back-off.
func (pol cutPolicy) afterStaging(s cutSchedule, start, end time.Time, err error, seq, sent uint64) cutSchedule {
	s = pol.after(s, start, end, err, seq)
	if failedSend(err, sent) {
		if !errors.Is(err, storage.ErrCutLocalRoom) { // after counted it
			s.failedSends++
		}
		if t := end.Add(failedSendWait(pol.interval, s.failedSends)); t.After(s.retryAt) {
			s.retryAt = t
		}
	}
	return s
}

// failedSend: an attempt that ended without success (a failure, or a yield
// that discards its work) having sent objects. A slot wait sends nothing.
func failedSend(err error, sent uint64) bool {
	return err != nil && sent > 0
}

// sendHold is what the failed attempts of a volume leave to both its loops.
type sendHold struct {
	until  time.Time // no automatic attempt before it (zero: none)
	failed int       // the failed attempts that count for failedSendWait
	seq    uint64    // the layer's CutSeq after the last of them: any later success ends the count
}

// holdSends sets volumeID's 'not before' for automatic cuts to until (never
// earlier than it is) and its count of failed attempts. Both loops of the
// volume read it: after an unsuccessful sending attempt neither loop retries
// before it, in the same live process (attempts, not bytes).
func (p *DurableProvider) holdSends(volumeID string, until time.Time, failed int, seq uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sendHold == nil {
		p.sendHold = map[string]sendHold{}
	}
	h := p.sendHold[volumeID]
	h.failed, h.seq = failed, seq
	if until.After(h.until) {
		h.until = until
	}
	p.sendHold[volumeID] = h
}

// failedSends is the number of volumeID's failed attempts, of both loops,
// since the last success; seq is the layer's CutSeq now.
func (p *DurableProvider) failedSends(volumeID string, seq uint64) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if h := p.sendHold[volumeID]; h.seq == seq {
		return h.failed
	}
	return 0
}

// autoSendLock is volumeID's lock over one automatic attempt: the hold is
// checked, the attempt runs and the hold is updated under it, so the two
// loops of a volume never both send within failedSendWait.
func (p *DurableProvider) autoSendLock(volumeID string) *sync.Mutex {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sendLock == nil {
		p.sendLock = map[string]*sync.Mutex{}
	}
	m := p.sendLock[volumeID]
	if m == nil {
		m = &sync.Mutex{}
		p.sendLock[volumeID] = m
	}
	return m
}

// sendsHeldUntil is volumeID's 'not before' (zero: none).
func (p *DurableProvider) sendsHeldUntil(volumeID string) time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.sendHold[volumeID].until
}

// failedSendWait is the wait after the n-th failed attempt in a row that sent
// objects or found no local room: firstFailedSendWait, doubling up to
// maxFailedSendWait and never longer than T, or chunkLocalRoomRetry when T = 0.
// Nothing that a failed attempt sent is used again, so the waits grow.
func failedSendWait(interval time.Duration, n int) time.Duration {
	if interval <= 0 {
		return chunkLocalRoomRetry
	}
	wait := firstFailedSendWait
	for ; n > 1 && wait < maxFailedSendWait; n-- {
		wait *= 2
	}
	return min(wait, interval, maxFailedSendWait)
}

// initialCutSchedule starts a fresh schedule at now; seq is the layer's
// CutSeq at start, so a cut already made is not taken in as new. The first
// timer cut is due within min(T, startCutWithin).
func initialCutSchedule(volumeID string, interval time.Duration, now time.Time, stagger bool, seq uint64) cutSchedule {
	s := cutSchedule{lastSuccess: now, seenSeq: seq}
	if stagger && interval > 0 {
		phase := hostlimit.Phase(volumeID, min(interval, startCutWithin))
		startup := hostlimit.Phase(volumeID+":startup", min(interval, 10*time.Second))
		s.firstDue = now.Add(max(phase, startup))
	} else if interval > startCutWithin {
		s.firstDue = now.Add(startCutWithin)
	}
	return s
}

// chunkLoop runs the volume's automatic cuts under cutPolicy. A refused
// cut (not a healthy primary of this lineage, BASE install) is expected
// and logged only when it is something else. A fenced layer can never
// publish again: the loop ends.
func (p *DurableProvider) chunkLoop(ctx context.Context, volumeID string, layer storage.ChunkLayer, done chan struct{}, wait *cutWaitSlot, attempted func(storage.ChunkLayerStats, storage.ChunkLayerStats, error)) {
	defer close(done)
	pol := cutPolicy{
		interval:   p.cutTimer(volumeID),
		minSpacing: chunkCutMinSpacing,
		backoffMin: chunkCutBackoffMin,
		backoffMax: chunkCutBackoffMax,
		distance:   cutDistanceBlocks(p.cfg.ChunkCutDistanceBytes, layerBlockSize(layer)),
	}
	s := initialCutSchedule(volumeID, pol.interval, time.Now(), p.cfg.ChunkStagger, layer.Stats().CutSeq)
	if wait != nil {
		s.slotWaits = wait.status(0).HostSlotWaits
	}
	// A due cut waits for a host slot in due order: it holds a ticket from
	// its first attempt until it is admitted, a cut succeeds, the refusal
	// is not a wait, or the loop ends.
	taker, _ := p.cfg.ChunkBudget.(interface {
		TakeTicket(dueHostNs int64) (*hostlimit.Ticket, error)
	})
	var ticket *hostlimit.Ticket
	// requeue: an attempt of this turn was admitted on its ticket and then
	// failed, so every later ticket of the turn goes to the back of the queue
	// (the host's now), never back to the schedule's due time ahead of the
	// cuts that waited. Only a success ends the turn; a wait, a refusal or a
	// dropped ticket leaves it set.
	requeue := false
	dropTicket := func(reason string) {
		if ticket != nil {
			ticket.Close()
			ticket = nil
			wait.dropped(reason)
		}
	}
	defer dropTicket("")
	t := time.NewTicker(chunkSchedulePoll)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if layer.Fenced() {
			return
		}
		ls := layer.Stats()
		start := time.Now()
		seen := s.seenSeq
		s = s.observe(ls.CutSeq, start)
		if s.seenSeq != seen {
			dropTicket("") // a cut succeeded: the wait is over
		}
		wait.record(s, ticket)
		if p.quietVolume(volumeID, layer) {
			// A quiet opening admits no automatic cut, for any reason. It
			// is no attempt: nothing recorded (no after, back-off or
			// spacing), so the first write finds the cut due as today.
			dropTicket("")
			continue
		}
		reason, ok := pol.due(s, start, ls.Reconciling, pol.levelReached(layer))
		if ok && start.Before(p.sendsHeldUntil(volumeID)) {
			ok = false // a failed attempt of this volume sent objects within T
		}
		if !ok {
			// Not attempting (backoff, spacing, reconciling): a ticket held
			// now would make other volumes wait for a cut that does not come.
			dropTicket("")
			continue
		}
		cutCtx, cancel := p.chunkCutContext(ctx)
		// A scheduled cut: a plain detach may preempt it (CutTime r7).
		cutCtx = storage.WithScheduledCut(cutCtx)
		cutCtx = storage.WithCutReason(cutCtx, reason)
		if taker != nil && ticket == nil {
			dueAt := s.lastSuccess.Add(pol.interval)
			if !s.firstDue.IsZero() {
				dueAt = s.firstDue
			}
			due := hostlimit.HostTime(dueAt)
			if requeue || reason == storage.CutReasonLevel {
				// The level is due at the poll that saw it, not at the
				// timer's deadline.
				due = hostlimit.HostNow()
			}
			tk, terr := taker.TakeTicket(due)
			if terr != nil {
				// No place in the queue: no cut, which would pass every
				// earlier ticket; status says why, and the next poll tries
				// again.
				wait.dropped("no ticket: " + terr.Error())
				cancel()
				continue
			}
			ticket = tk
		}
		if ticket != nil {
			cutCtx = hostlimit.WithTicket(cutCtx, ticket)
		}
		trace := p.testChunkLoopTrace
		if trace != nil {
			trace("due", ls.LastCutNs, false)
		}
		lock := p.autoSendLock(volumeID)
		lock.Lock()
		if time.Now().Before(p.sendsHeldUntil(volumeID)) {
			lock.Unlock() // the other loop's attempt sent and failed meanwhile
			cancel()
			dropTicket("")
			continue
		}
		putsBefore := layer.Stats().PutsIssued
		var err error
		if pc, ok := layer.(storage.ChunkPeriodicCutter); ok {
			// A cut that completed after this decision (an explicit one
			// running meanwhile) restarted the timer: no cut now.
			var skipped bool
			_, skipped, err = pc.CutUnlessCutSince(cutCtx, ls.CutSeq)
			if trace != nil {
				trace("cut", ls.LastCutNs, skipped)
			}
			if skipped {
				lock.Unlock()
				if attempted != nil {
					attempted(ls, layer.Stats(), nil)
				}
				cancel()
				dropTicket("")
				continue
			}
		} else {
			_, err = layer.Cut(cutCtx)
			if trace != nil {
				trace("cut", ls.LastCutNs, false)
			}
		}
		cancel()
		consumed := ticket != nil && ticket.Consumed()
		if consumed {
			ticket = nil // admitted: the limiter consumed it, whatever the cut did after
		}
		switch {
		case err == nil:
			requeue = false
		case consumed:
			requeue = true
		}
		switch {
		case err == nil:
			dropTicket("") // admitted: the limiter consumed it
		case errors.Is(err, hostlimit.ErrSlotsHeld):
			// a wait: keep the place
		default:
			dropTicket(err.Error())
		}
		after := layer.Stats()
		if attempted != nil {
			attempted(ls, after, err)
		}
		end := time.Now()
		sent := after.PutsIssued - putsBefore
		s.failedSends = p.failedSends(volumeID, after.CutSeq) // the snapshots' too
		s = pol.afterStaging(s, start, end, err, after.CutSeq, sent)
		if s.failedSends > 0 {
			until := time.Time{}
			if failedSend(err, sent) {
				until = end.Add(failedSendWait(pol.interval, s.failedSends))
			}
			p.holdSends(volumeID, until, s.failedSends, after.CutSeq)
		}
		lock.Unlock()
		wait.record(s, ticket)
		if err != nil && !errors.Is(err, storage.ErrChunkCaptureRefused) && !errors.Is(err, storage.ErrCutYielded) && ctx.Err() == nil {
			if note, stuck := capturePendingNote(err); stuck {
				log.Printf("durable: %s chunk cut for volume=%s REFUSED: %s (retry in %s)", reason, volumeID, note, s.backoff)
			} else {
				log.Printf("durable: %s chunk cut for volume=%s: %v (retry in %s)", reason, volumeID, err, s.backoff)
			}
		}
	}
}

// chunkBackground owns both workers and their cancellation. A fence is observed
// even while either worker is waiting on a cooperative remote call. INV-MAINT-JOIN:
// done closes only after every admitted worker has returned.
func (p *DurableProvider) chunkBackground(ctx context.Context, cancel context.CancelFunc, volumeID string, layer storage.ChunkLayer, done chan struct{}, current func() bool, snapshots *snapshotSlot, cutWait *cutWaitSlot, kick chan struct{}, named bool, armed time.Time) {
	if hook := chunkBackgroundStartHook; hook != nil {
		hook()
	}
	defer close(done)
	defer cancel()
	var workers sync.WaitGroup
	// Both background publishers share this in-process stall count. The layer
	// rechecks its counters under its capture lock before discarding anything.
	var attemptMu sync.Mutex
	var firstAttempt *maintenanceStart
	initial := layer.Stats()
	// The killed-start wait is the layout's whose objects are named by content
	// (a first cut may adopt what its predecessor uploaded, and a pass that ran
	// first would delete it). A named volume has none: its objects carry their
	// session's number, a cut opens a new session and adopts nothing of an
	// ended one, and a pass deletes only names at or below the record it read.
	if initial.DirtyChunks > 0 && !named {
		firstAttempt = &maintenanceStart{attempts: cutAttempts(initial), deadline: time.Now().Add(p.cfg.ChunkMaintenanceInterval)}
	}
	zeroProgress := 0
	lastStaged, lastSeq := initial.StagedChunks, initial.CutSeq
	attempted := func(before, after storage.ChunkLayerStats, err error) {
		attemptMu.Lock()
		defer attemptMu.Unlock()
		// Requests do not run this callback. Their intervening progress must
		// still break the streak, even if this background attempt staged nothing.
		intervened := before.StagedChunks != lastStaged || before.CutSeq != lastSeq
		lastStaged = max(lastStaged, before.StagedChunks, after.StagedChunks)
		lastSeq = max(lastSeq, before.CutSeq, after.CutSeq)
		if intervened {
			zeroProgress = 0
		}
		if after.StagedChunks < lastStaged || after.CutSeq < lastSeq {
			return
		}
		if err == nil || after.StagedChunks > before.StagedChunks || after.CutSeq != before.CutSeq {
			zeroProgress = 0
			return
		}
		var skip *SnapshotSkip
		if errors.Is(err, hostlimit.ErrSlotsHeld) || errors.Is(err, storage.ErrChunkCaptureRefused) || errors.As(err, &skip) {
			return // no attempt against the store ran
		}
		zeroProgress++
		if zeroProgress < chunkZeroProgressLimit || p.cfg.ChunkMaintenance == nil {
			return
		}
		if drop, ok := layer.(storage.ChunkStagedDiscarder); ok && drop.DiscardStagedIfUnchanged(after.StagedChunks, after.CutSeq) {
			log.Printf("durable: maintenance volume=%s: yielding staged session after %d zero-progress attempts", volumeID, zeroProgress)
			zeroProgress = 0
			select {
			case kick <- struct{}{}:
			default:
			}
		}
	}
	if p.automaticCuts(p.cutTimer(volumeID)) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			cutDone := make(chan struct{})
			p.chunkLoop(ctx, volumeID, layer, cutDone, cutWait, attempted)
		}()
	}
	if p.cfg.ChunkMaintenanceInterval > 0 && p.cfg.ChunkMaintenance != nil {
		workers.Add(1)
		go func() {
			defer workers.Done()
			p.chunkMaintenanceLoop(ctx, volumeID, layer, current, kick, firstAttempt, named, armed)
		}()
	}
	if snapshots != nil {
		workers.Add(1)
		go func() { defer workers.Done(); p.chunkSnapshotLoop(ctx, volumeID, layer, current, snapshots, attempted) }()
	}
	timer := time.NewTicker(chunkSchedulePoll)
	defer timer.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-timer.C:
			if layer.Fenced() {
				cancel()
			}
			// The look that keeps an idle volume's age at zero, also while a
			// long cut runs or with the timer off.
			if u, ok := layer.(storage.ChunkUnsaved); ok {
				u.Unsaved()
			}
		}
	}
	workers.Wait()
}

// maintenanceCurrent binds the pass to the attached handle AND its lineage.
// The projection can remain healthy while a different owner replaces it.
func (p *DurableProvider) maintenanceCurrent(volumeID string, h *volHandle, layer storage.ChunkLayer, lin chunkLineage) bool {
	p.mu.Lock()
	active := !p.closed && p.volumes[volumeID] == h && h.chunk == layer
	p.mu.Unlock()
	cur := p.view.Projection()
	return active && chunkAuthority(cur, volumeID) && cur.VolumeID == lin.volumeID && cur.ReplicaID == lin.replicaID && cur.Epoch == lin.epoch && cur.EndpointVersion == lin.endpoint
}

// chunkBackgroundStartHook, tests only: runs when the loop's worker starts,
// before anything of it.
var chunkBackgroundStartHook func()

// namedFirstPassSpread is the range a named volume's FIRST pass after a start is
// spread over (its stable phase over min(interval, this)): the pass is DUE
// within it of the loop's arm, for every start. Not a bound on when a pass is
// done. A control timer; nothing safe depends on it.
var namedFirstPassSpread = 30 * time.Second // a var only so tests can shorten it

// maintenanceKickRetry is how soon a kicked pass that found the volume busy
// (a cut session open: the cleaning never runs during one) is tried again.
var maintenanceKickRetry = 30 * time.Second // a var only so tests can shorten it

// maintenanceSnapshotProbeInterval costs one HEAD read per attached volume per
// 30 seconds (about 7 reads/s at 200 volumes). This is a scheduling hint only;
// the existing cleaning session still requires an idle, matching HEAD.
const maintenanceSnapshotProbeInterval = 30 * time.Second

func (p *DurableProvider) maintenanceSnapshots(ctx context.Context, volumeID string) (map[string]struct{}, error) {
	p.mu.Lock()
	h := p.volumes[volumeID]
	var remote storage.ChunkRemote
	if h != nil {
		remote = h.layoutRemote
	}
	p.mu.Unlock()
	probe, ok := remote.(interface {
		ProbeSnapshots(context.Context) (map[string]struct{}, error)
	})
	if !ok {
		return nil, nil
	} // no attached runtime, no scheduling inference
	return probe.ProbeSnapshots(ctx)
}

// KickMaintenance asks the volume's maintenance loop for one pass now, as
// after a snapshot delete. It reports whether a running loop was there to
// ask (a stopped or ended loop is not); kicks coalesce, and the pass is the
// same bounded pass the timer runs.
func (p *DurableProvider) KickMaintenance(volumeID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	h := p.volumes[volumeID]
	if h == nil || h.maintKick == nil || h.chunkStop == nil || h.chunkDone == nil {
		return false
	}
	select {
	case <-h.chunkDone:
		return false // the loop ended (fence, lineage change) and was not re-armed
	default:
	}
	select {
	case h.maintKick <- struct{}{}:
	default: // a pass is already asked for
	}
	return true
}

// maintenanceStart bounds only the first cleaning of an initially dirty layer.
// Store-attempt counters include periodic, scheduled, and operator-request cuts.
// Refusals did not attempt the store and cannot release this startup wait.
type maintenanceStart struct {
	attempts uint64
	deadline time.Time
}

// kickedFirstCut is the first cut attempt a kick starts during the startup
// wait. After a restart with dirty chunks, cleaning waits for the first cut
// attempt or one interval. With background capture off no cut comes on its
// own, so a kick through KickMaintenance (a snapshot delete on the holder's
// route; a probe's noticed deletion does not) attempts it now. The attempt
// runs beside the wait, which still ends when the attempt counters move or
// the interval passes, and also when this attempt returns, whatever its
// result (a refused or yielded attempt moves no counter). At most one is started; none while a
// cut is running, whoever started it (that cut is the first attempt).
type kickedFirstCut struct {
	done   chan struct{}
	cancel context.CancelFunc
}

func (k *kickedFirstCut) start(p *DurableProvider, ctx context.Context, volumeID string, layer storage.ChunkLayer, current func() bool, first *maintenanceStart) {
	if k.done != nil || p.cutTimer(volumeID) > 0 {
		return
	}
	st := layer.Stats()
	if cutAttempts(st) != first.attempts || !time.Now().Before(first.deadline) || st.CurrentCut != nil || layer.Fenced() || !current() {
		return
	}
	log.Printf("durable: maintenance volume=%s: kicked during the startup wait: attempting the first cut now", volumeID)
	cutCtx, cancel := p.chunkCutContext(ctx)
	// The check above and the capture lock are two steps, and a cut queues
	// for the lock: the capture gate rechecks under the lock, so an attempt
	// that queued behind another one is refused instead of cutting again.
	// The recheck also refuses an attempt that gets the lock only after the
	// wait's deadline: the wait has ended then and the cleaning may run.
	// Only a cut holding the capture lock moves the counters, so once the
	// recheck passes it holds for the rest of this attempt's admissions.
	attempts, deadline := first.attempts, first.deadline
	var admitted atomic.Bool
	cutCtx = context.WithValue(cutCtx, captureGuardKey{}, func() error {
		if admitted.Load() {
			return nil
		}
		if cutAttempts(layer.Stats()) != attempts {
			return errFirstCutAttempted
		}
		if !time.Now().Before(deadline) {
			return errFirstCutLate
		}
		admitted.Store(true)
		return nil
	})
	k.done, k.cancel = make(chan struct{}), cancel
	go func(done chan struct{}) {
		defer close(done)
		defer cancel()
		_, err := layer.Cut(cutCtx)
		log.Printf("durable: maintenance volume=%s: first cut attempt after the kick returned (err=%v)", volumeID, err)
	}(k.done)
}

type captureGuardKey struct{}

var errFirstCutAttempted = errors.New("durable: the first cut was already attempted")

// errFirstCutLate refuses a kicked first cut that reaches the capture lock
// only after the startup wait's deadline.
var errFirstCutLate = errors.New("durable: the startup wait ended before the kicked first cut was admitted")

// captureGuard runs the check a cut's context carries, if any. The capture
// gate calls it with the capture lock held.
func captureGuard(ctx context.Context) error {
	if check, ok := ctx.Value(captureGuardKey{}).(func() error); ok {
		return check()
	}
	return nil
}

// join cancels and waits for the attempt when the loop ends.
func (k *kickedFirstCut) join() {
	if k.done != nil {
		k.cancel()
		<-k.done
	}
}

func cutAttempts(st storage.ChunkLayerStats) uint64 {
	return st.CutsOK + st.CutsNoop + st.CutsFailed
}

func (p *DurableProvider) chunkMaintenanceLoop(ctx context.Context, volumeID string, layer storage.ChunkLayer, current func() bool, kick <-chan struct{}, firstAttempt *maintenanceStart, named bool, armed time.Time) {
	interval := p.cfg.ChunkMaintenanceInterval
	// The first due is counted from THE LOOP's ARM (the opening's end, taken before this worker was started), not
	// from when this line runs: a worker that starts late keeps the original deadline, and a due already past
	// expires at once. A caller that hands no arm is the arm.
	if armed.IsZero() {
		armed = time.Now()
	}
	due := armed.Add(interval)
	if p.cfg.ChunkStagger {
		due = armed.Add(hostlimit.Phase(volumeID+":maintenance", interval))
	}
	if named {
		// A named volume's first pass is DUE within the spread of the loop's
		// arm, at every start: its stable phase over the whole interval would
		// never come for a volume whose sessions are shorter than that phase.
		due = armed.Add(hostlimit.Phase(volumeID+":maintenance", min(interval, namedFirstPassSpread)))
	}
	timer := time.NewTimer(time.Until(due))
	defer timer.Stop()
	var probe <-chan time.Time
	var seen, observed map[string]struct{}
	readSnapshots := func() {
		if ctx.Err() != nil || layer.Fenced() || !current() {
			return
		}
		timeout := p.cfg.ChunkMaintenanceTimeout
		if timeout <= 0 {
			timeout = time.Minute
		}
		_ = boundedPass(ctx, layer, current, timeout, func(readCtx context.Context) error {
			names, err := p.maintenanceSnapshots(readCtx, volumeID)
			if err == nil {
				observed = names
			}
			return err
		})
	}
	if p.cfg.ChunkLayoutHeadFor != nil {
		tick := time.NewTicker(maintenanceSnapshotProbeInterval)
		defer tick.Stop()
		probe = tick.C
		readSnapshots() // establish a baseline without asking for a pass
		seen = observed
	}
	kicked := false
	var firstCut kickedFirstCut
	defer firstCut.join()
	for {
		routeKick := false // this turn's kick came through KickMaintenance (a snapshot delete), not the probe
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		case <-probe:
			if ctx.Err() != nil || layer.Fenced() || !current() {
				return
			}
			observed = nil
			readSnapshots()
			if observed == nil {
				continue
			} // unknown is never an empty set
			missing := false
			for name := range seen {
				if _, ok := observed[name]; !ok {
					missing = true
					break
				}
			}
			if seen == nil {
				seen = make(map[string]struct{})
			}
			// Remember additions too: deleting one before the next ordinary pass
			// must still be noticed. Keep missing names pending until a pass ends.
			for name := range observed {
				seen[name] = struct{}{}
			}
			if !missing {
				continue
			}
			kicked = true
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-kick:
			kicked, routeKick = true, true
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
		if firstAttempt != nil {
			if routeKick {
				firstCut.start(p, ctx, volumeID, layer, current, firstAttempt)
			}
			// The engine counters cover request cuts too, not just these workers.
			// One interval bounds this scheduling wait; HEAD still decides safety.
			if cutAttempts(layer.Stats()) == firstAttempt.attempts && time.Now().Before(firstAttempt.deadline) {
				log.Printf("durable: maintenance volume=%s: waiting for first cut attempt (startup interval remaining %s)", volumeID, time.Until(firstAttempt.deadline))
			}
		wait:
			for cutAttempts(layer.Stats()) == firstAttempt.attempts && time.Now().Before(firstAttempt.deadline) && !layer.Fenced() && current() {
				pause := time.NewTimer(min(chunkSchedulePoll, time.Until(firstAttempt.deadline)))
				select {
				case <-ctx.Done():
					pause.Stop()
					return
				case <-firstCut.done:
					// The kick's attempt returned, whatever its result (a refused
					// or yielded attempt moves no counter): the wait is over.
					pause.Stop()
					break wait
				case <-kick:
					pause.Stop()
					kicked = true
					firstCut.start(p, ctx, volumeID, layer, current, firstAttempt)
				case <-pause.C:
				}
			}
			firstAttempt = nil
		}
		if ctx.Err() != nil || layer.Fenced() {
			return
		}
		if !current() {
			return
		}
		timeout := p.cfg.ChunkMaintenanceTimeout
		if timeout <= 0 {
			timeout = time.Minute
		}
		p.mu.Lock()
		h := p.volumes[volumeID]
		var slot *maintenanceSlot
		if h != nil && h.chunk == layer {
			slot = h.maintenance
		}
		p.mu.Unlock()
		passCtx := ctx
		if slot != nil {
			slot.begin()
			passCtx = context.WithValue(ctx, maintenanceContextKey{}, slot)
		}
		if p.quietVolume(volumeID, layer) {
			// Every pass, the timer's, a kick's or a probe's: a delete is
			// explicit, a further retirement is not.
			passCtx = context.WithValue(passCtx, quietPassKey{}, true)
		}
		err := maintenancePass(passCtx, layer, current, timeout, func(passCtx context.Context) error {
			return p.cfg.ChunkMaintenance(passCtx, volumeID)
		})
		if slot != nil {
			slot.end(err)
		}
		if err == nil && observed != nil {
			seen = observed
		}
		if err != nil && ctx.Err() == nil {
			log.Printf("durable: maintenance volume=%s: %v", volumeID, err)
		}
		// The holder's cleaning may be the first call to see HEAD move away
		// (an idle volume runs no cut): its refusal latches the layer too.
		if obs, ok := layer.(interface{ ObserveRemoteError(error) error }); ok && err != nil {
			_ = obs.ObserveRemoteError(err)
		}
		// Completion-relative reset coalesces all elapsed ticks; no catch-up queue.
		// A kick stays pending until a pass the volume did not refuse as busy:
		// while a session is open, every retry comes after the short delay,
		// not an interval later. The delay only paces the retries; whether a
		// pass may clean is decided by HEAD's activity, never by this timer.
		next := interval
		if kicked && errors.Is(err, layout.ErrBusy) {
			if maintenanceKickRetry < next {
				next = maintenanceKickRetry
			}
		} else {
			kicked = false
		}
		timer.Reset(next)
	}
}

// boundedPass runs fn with a context that ends after timeout, or as soon
// as the layer is fenced or the attachment is no longer current. The
// projection has no change channel: one bounded watcher belongs to the
// pass, never to an individual tick, and is joined before return.
func boundedPass(ctx context.Context, layer storage.ChunkLayer, current func() bool, timeout time.Duration, fn func(context.Context) error) error {
	var passCtx context.Context
	var cancel context.CancelFunc
	if timeout > 0 {
		passCtx, cancel = context.WithTimeout(ctx, timeout)
	} else {
		passCtx, cancel = context.WithCancel(ctx)
	}
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		tick := time.NewTicker(chunkSchedulePoll)
		defer tick.Stop()
		for {
			select {
			case <-passCtx.Done():
				return
			case <-tick.C:
				if layer.Fenced() || !current() {
					cancel()
					return
				}
			}
		}
	}()
	err := fn(passCtx)
	cancel()
	<-watchDone
	return err
}

func (p *DurableProvider) stopChunkLoop(h *volHandle) {
	p.mu.Lock()
	stop, done := h.chunkStop, h.chunkDone
	p.mu.Unlock()
	if stop != nil {
		stop()
	}
	// Every concurrent stopper joins the same lifetime; none can clear ownership
	// while an earlier stopper is still waiting for an admitted remote call.
	if done != nil {
		<-done
	}
	p.mu.Lock()
	if h.chunkDone == done {
		h.chunkStop = nil
		h.chunkDone = nil
	}
	p.mu.Unlock()
}

func (p *DurableProvider) chunkLayer(volumeID string) (storage.ChunkLayer, error) {
	_, layer, err := p.chunkHandle(volumeID)
	return layer, err
}

// chunkHandle resolves volumeID's handle and its attached layer in one
// critical section; the caller keeps using that handle even if Close
// removes it from the map afterwards.
func (p *DurableProvider) chunkHandle(volumeID string) (*volHandle, storage.ChunkLayer, error) {
	p.mu.Lock()
	h, ok := p.volumes[volumeID]
	var layer storage.ChunkLayer
	awaiting := false
	if ok {
		layer, awaiting = h.chunk, h.waitGen != 0
	}
	p.mu.Unlock()
	switch {
	case !ok:
		return nil, nil, ErrVolumeNotOpen
	case layer == nil && awaiting:
		return nil, nil, ErrChunkAwaitingAuthority
	case layer == nil:
		return nil, nil, ErrNotChunkVolume
	}
	return h, layer, nil
}

// CaptureVolume takes one quiesced cut of volumeID and publishes it to the
// remote. It returns the cut's LSN.
func (p *DurableProvider) CaptureVolume(ctx context.Context, volumeID string) (uint64, error) {
	ctx, cancel := p.chunkCutContext(ctx)
	defer cancel()
	layer, err := p.chunkLayer(volumeID)
	if err != nil {
		return 0, err
	}
	return layer.Capture(ctx)
}

// MakeVolumeRemoteDurable returns nil only once volumeID's writes up to lsn
// are published in the remote HEAD (snapshot, detach, migrate).
func (p *DurableProvider) MakeVolumeRemoteDurable(ctx context.Context, volumeID string, lsn uint64) error {
	ctx, cancel := p.chunkCutContext(ctx)
	defer cancel()
	layer, err := p.chunkLayer(volumeID)
	if err != nil {
		return err
	}
	return layer.MakeRemoteDurable(hostlimit.WithClass(ctx, hostlimit.Urgent), lsn)
}

// chunkFenced refuses a volume whose layer attached fenced: HEAD belongs to
// a newer epoch or another holder (another server serving this replica),
// so this host must not serve it (integration ruling F2).
func chunkFenced(volumeID string, h *volHandle) error {
	if h.chunk != nil && h.chunk.Fenced() {
		return fmt.Errorf("durable: volume %s: HEAD belongs to a newer epoch or another holder: %w", volumeID, storage.ErrChunkLayerFenced)
	}
	return nil
}

// CutVolume takes one quiesced cut of volumeID and returns what it
// installed: the cut LSN, the HEAD (the current one when nothing changed)
// and the cut's statistics (B9 W2 Â§2.4, Â§3.1). With minLSN > 0 it is
// MakeRemoteDurable(minLSN) returning the cut: an LSN never written is
// refused before anything is published, and the cut must reach minLSN.
func (p *DurableProvider) chunkCutContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := p.cfg.ChunkCutTimeout
	if timeout <= 0 {
		timeout = storage.DefaultCutProgressWindow
	}
	return storage.WithCutProgressWindow(ctx, timeout)
}

func (p *DurableProvider) CutVolume(ctx context.Context, volumeID string, minLSN uint64) (storage.ChunkCutResult, error) {
	ctx, cancel := p.chunkCutContext(ctx)
	defer cancel()
	h, layer, err := p.chunkHandle(volumeID)
	if err != nil {
		return storage.ChunkCutResult{}, storage.CutWindowError(ctx, err)
	}
	if hook := p.testAfterChunkResolve; hook != nil {
		hook()
	}
	if minLSN > 0 {
		if last := h.storage.NextLSN() - 1; minLSN > last {
			return storage.ChunkCutResult{}, fmt.Errorf("durable: cut of %s to LSN %d: that LSN was never written (last %d)", volumeID, minLSN, last)
		}
	}
	if minLSN > 0 {
		ctx = hostlimit.WithClass(ctx, hostlimit.Urgent)
	}
	r, err := layer.Cut(ctx)
	if err != nil {
		return storage.ChunkCutResult{}, storage.CutWindowError(ctx, err)
	}
	if r.H < minLSN {
		return storage.ChunkCutResult{}, fmt.Errorf("durable: cut of %s reached LSN %d, below %d", volumeID, r.H, minLSN)
	}
	return r, nil
}

// CutTicket is a place in the host's queue of cuts, beside those of the timers;
// nil when no host limit is set. WithTicket gives it to the cut.
func (p *DurableProvider) CutTicket(dueHostNs int64) (*hostlimit.Ticket, error) {
	taker, ok := p.cfg.ChunkBudget.(interface {
		TakeTicket(dueHostNs int64) (*hostlimit.Ticket, error)
	})
	if !ok {
		return nil, nil
	}
	return taker.TakeTicket(dueHostNs)
}

// AdmitManualCut reserves capture without queueing. The control owns the
// returned worker and must run it once, including when shutdown cancels it.
func (p *DurableProvider) AdmitManualCut(ctx context.Context, volumeID string, minLSN uint64, id string) (func(context.Context) (storage.ChunkCutResult, error), error) {
	h, layer, err := p.chunkHandle(volumeID)
	if err != nil {
		return nil, err
	}
	if minLSN > 0 && minLSN > h.storage.NextLSN()-1 {
		return nil, fmt.Errorf("durable: cut to LSN %d was never written", minLSN)
	}
	work, err := storage.AdmitManualChunkCut(ctx, layer, id)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context) (storage.ChunkCutResult, error) {
		if minLSN > 0 {
			ctx = hostlimit.WithClass(ctx, hostlimit.Urgent)
		}
		r, err := work(ctx)
		if err == nil && r.H < minLSN {
			err = fmt.Errorf("durable: cut reached LSN %d, below %d", r.H, minLSN)
		}
		return r, err
	}, nil
}

// DetachVolume is a clean stop's final cut (B9 W2 Â§3.6): it stops the
// volume's frontend I/O and waits for the I/O already admitted to finish,
// stops the periodic cuts, then publishes one cut with HEAD state detached.
// It also returns the last LSN written. The freeze (drain + final cut) is
// bounded by DetachFreezeTimeout and ctx. After a successful detach the
// volume stays stopped for this process, through any later RecoverVolume,
// and a repeated call returns the first result. A failed detach never leaves
// the guest frozen by a detach that did not happen (MIGRATION E4):
//   - nothing published (the drain or the cut failed before its CAS, or the
//     CAS was refused, or an unresolved detach CAS was cancelled): serving
//     resumes and ErrDetachAborted is returned;
//   - the detach CAS applied (its reply was lost): the detached result;
//   - HEAD belongs to another holder: stays stopped (fenced);
//   - undecidable (HEAD unreadable): stays stopped, ErrDetachOutcomeUnknown.
func (p *DurableProvider) DetachVolume(ctx context.Context, volumeID string) (storage.ChunkCutResult, uint64, error) {
	return p.detachVolume(ctx, volumeID, false)
}

// DetachVolumeFrozen uses one budgeted cut when the guest is already frozen.
func (p *DurableProvider) DetachVolumeFrozen(ctx context.Context, volumeID string, opts storage.FrozenDetachOptions) (storage.ChunkCutResult, uint64, error) {
	ctx, err := storage.WithFrozenDetach(ctx, opts)
	if err != nil {
		return storage.ChunkCutResult{}, 0, err
	}
	return p.detachVolume(ctx, volumeID, false)
}

// ErrPlainDetachBusy refuses a plain detach without closing frontend admission.
var ErrPlainDetachBusy = errors.New("durable: plain detach requires idle frontend I/O")

// DetachVolumePlain bypasses pre-copy cost admission only after atomically
// closing an idle frontend (including a closed handle). M5 PlainStop -> Quiesce uses
// only the caller context, not the live-serving freeze timer.
func (p *DurableProvider) DetachVolumePlain(ctx context.Context, volumeID string) (storage.ChunkCutResult, uint64, error) {
	result, last, err := p.detachVolume(ctx, volumeID, true)
	if err != nil && !errors.Is(err, ErrNotChunkVolume) && !errors.Is(err, ErrChunkAwaitingAuthority) {
		return result, last, err
	}
	// INV-WS-SEAL-REPLAY-001: success is always a fresh remote proof, also
	// after restart when no layer exists, including deferred authority startup.
	// A cached result is not sufficient.
	return p.replayPlainSeal(ctx, volumeID, result)
}

func (p *DurableProvider) detachVolume(ctx context.Context, volumeID string, plain bool) (storage.ChunkCutResult, uint64, error) {
	p.mu.Lock()
	h, ok := p.volumes[volumeID]
	p.mu.Unlock()
	if !ok {
		return storage.ChunkCutResult{}, 0, ErrVolumeNotOpen
	}
	h.attachMu.Lock()
	defer h.attachMu.Unlock()
	if h.settling {
		return storage.ChunkCutResult{}, 0, ErrDetachOutcomeUnknown
	}
	layer, err := p.chunkLayer(volumeID)
	if err != nil {
		return storage.ChunkCutResult{}, 0, err
	}
	if plain {
		if err := ctx.Err(); err != nil {
			return storage.ChunkCutResult{}, 0, err
		}
	}
	guestFreeze, guestFrozen := storage.FrozenDetachFromContext(ctx)
	precopy := (p.cfg.ChunkDetachPrecopy || guestFrozen) && !plain
	freeze := p.cfg.DetachFreezeTimeout
	if freeze <= 0 {
		freeze = defaultDetachFreezeTimeout
	}
	if guestFrozen && !guestFreeze.AllowOverBudget {
		freeze = detachFreezeTarget
	} else if precopy && !guestFrozen {
		// Admission's five-second ceiling is also the physical final-freeze
		// deadline; the ordinary detach timeout may be longer (20s by default).
		freeze = min(freeze, detachFreezeTarget)
	}
	// One freeze budget covers the drain, the final cut AND the settlement:
	// the cut gets three quarters, the settlement what is left. The bound is
	// cooperative (contexts): a syscall that never returns is not bounded here.
	var start time.Time
	// stopIOBegan is the backend's flip (admission closed, under its mu: an
	// I/O whose gate runs after it is refused; one gated before it is
	// admitted even if it registers later), stopIOReturned when the admitted
	// I/O has drained; both are logged so a measurement can tell a refusal
	// after the flip from an admitted I/O that failed.
	var stopIOBegan, stopIOReturned time.Time
	defer func() {
		if !stopIOReturned.IsZero() {
			// Emit after the cut releases its barrier, using the actual times.
			if !stopIOBegan.IsZero() {
				log.Printf("durable: volume=%s admission closed at %s", volumeID, stopIOBegan.UTC().Format(time.RFC3339Nano))
			}
			log.Printf("durable: volume=%s StopIO returned at %s", volumeID, stopIOReturned.UTC().Format(time.RFC3339Nano))
		}
	}()
	accountCtx, countCAS := storage.WithChunkCASAccounting(ctx)
	var casAtFreeze uint64
	cutCtx, cancel := context.WithCancelCause(accountCtx)
	defer cancel(context.Canceled)
	var timer *time.Timer
	var settleDeadline time.Time
	beginFreeze := func() {
		if timer != nil {
			return
		}
		start = time.Now()
		if guestFrozen {
			start = guestFreeze.StartedAt
		}
		casAtFreeze = countCAS()
		if plain { // M5 PlainStop -> Quiesce: no live frontend, caller owns the bound.
			// The settlement keeps a reserve inside that bound: a cut run to
			// the caller's deadline would leave it no time to say what happened.
			settleDeadline, _ = ctx.Deadline()
			if !settleDeadline.IsZero() {
				remaining := max(time.Duration(0), time.Until(settleDeadline))
				timer = time.AfterFunc(remaining-min(plainSettleReserve, remaining/4), func() { cancel(context.DeadlineExceeded) })
			}
			return
		}
		operationStart := start
		if guestFrozen && guestFreeze.AllowOverBudget {
			operationStart = time.Now()
		}
		settleDeadline = operationStart.Add(freeze)
		remaining := max(time.Duration(0), time.Until(settleDeadline))
		// An already exhausted normal guest budget must reach the no-I/O
		// forecast refusal, rather than racing a zero-delay cancellation.
		if remaining > 0 {
			timer = time.AfterFunc(remaining*3/4, func() { cancel(context.DeadlineExceeded) })
		}
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
		if !plain && !start.IsZero() {
			if d := time.Since(start); d > detachFreezeTarget {
				log.Printf("durable: ALARM detach of volume=%s held guest I/O for %s (target %s, bound %s)", volumeID, d.Round(time.Millisecond), detachFreezeTarget, freeze)
			}
		}
	}()
	var resumed func()
	notifyDetach := func() {
		if hook := p.cfg.OnChunkDetach; hook != nil {
			attempt := hook(volumeID)
			if done := p.cfg.OnChunkDetachResumed; done != nil {
				resumed = func() { done(volumeID, attempt) }
			}
		}
	}
	var r storage.ChunkCutResult
	if guestFrozen {
		beginFreeze()
	}
	if precopy {
		owner, ok := layer.(interface {
			PrecopyDetachWithAdmission(context.Context, func(context.Context) (func(), error), func() bool) (storage.ChunkCutResult, error)
		})
		if !ok {
			return r, 0, fmt.Errorf("%w: layer lacks pre-copy", storage.ErrPrecopyUnknown)
		}
		// Notify outside captureMu: the host callback may take its own state lock.
		notifyDetach()
		// Cancel/join the periodic owner before any final freeze, while serving.
		p.stopChunkLoop(h)
		r, err = owner.PrecopyDetachWithAdmission(hostlimit.WithClass(cutCtx, hostlimit.Urgent), h.backend.BeginPrecopyPause, func() bool {
			if !h.backend.TryStopIO("chunk pre-copy: final detached cut") {
				return false
			}
			stopIOReturned = time.Now()
			stopIOBegan = h.backend.StopFlipAt()
			h.chunkDetach = true
			beginFreeze()
			if trace := p.testDetachTrace; trace != nil {
				trace("cut", settleDeadline.Add(-freeze/4))
			}
			return true
		})
		// Log only after capture releases its barrier; at most five records.
		for _, a := range r.Precopy.Rounds {
			p := a.FixedParts
			log.Printf("durable: pre-copy fixed spans volume=%s attempt=%d candidate_ms=%.3f window_setup_ms=%.3f publish_prepare_ms=%.3f manifest_ms=%.3f commit_state_ms=%.3f non_payload_copy_ms=%.3f barrier_overage_ms=%.3f live_drain_ms=%.3f live_capture_lock_ms=%.3f live_sync_ms=%.3f live_candidate_ms=%.3f live_other_ms=%.3f live_sync_lifecycle_wait_ms=%.3f live_sync_store_wait_ms=%.3f live_sync_group_commit_ms=%.3f live_sync_completion_wait_ms=%.3f", volumeID, a.Attempt, float64(p.Candidate)/float64(time.Millisecond), float64(p.WindowSetup)/float64(time.Millisecond), float64(p.PublishPrepare)/float64(time.Millisecond), float64(p.Manifest)/float64(time.Millisecond), float64(p.CommitState)/float64(time.Millisecond), float64(p.NonPayloadCopy)/float64(time.Millisecond), float64(a.BarrierOverage)/float64(time.Millisecond), float64(a.BarrierParts.Drain)/float64(time.Millisecond), float64(a.BarrierParts.StoreLock)/float64(time.Millisecond), float64(a.BarrierParts.DataSync)/float64(time.Millisecond), float64(a.BarrierParts.Candidate)/float64(time.Millisecond), float64(a.BarrierParts.Other)/float64(time.Millisecond), float64(a.BarrierParts.SyncPhases.LifecycleWaitNs)/float64(time.Millisecond), float64(a.BarrierParts.SyncPhases.StoreWaitNs)/float64(time.Millisecond), float64(a.BarrierParts.SyncPhases.GroupCommitNs)/float64(time.Millisecond), float64(a.BarrierParts.SyncPhases.CompletionWaitNs)/float64(time.Millisecond))
			log.Printf("durable: pre-copy attempt volume=%s attempt=%d drain_ms=%.3f barrier_ms=%.3f pause_ms=%.3f reason=%s tail=%d rate_samples=%d estimate_ms=%.3f frozen=%t fixed_ms=%.3f drain_cost_ms=%.3f store_lock_ms=%.3f local_sync_ms=%.3f head_cas_ms=%.3f readback_ms=%.3f map_persist_ms=%.3f other_fixed_ms=%.3f tail_ms=%.3f declared_freeze_ms=%.3f err=%s", volumeID, a.Attempt, float64(a.Drain)/float64(time.Millisecond), float64(a.Barrier)/float64(time.Millisecond), float64(a.Pause)/float64(time.Millisecond), a.Reason, a.TailBytes, a.RateSamples, float64(a.Estimate)/float64(time.Millisecond), a.Frozen, float64(a.Fixed)/float64(time.Millisecond), float64(a.FixedParts.Drain)/float64(time.Millisecond), float64(a.FixedParts.StoreLock)/float64(time.Millisecond), float64(a.FixedParts.DataSync)/float64(time.Millisecond), float64(a.FixedParts.HeadCAS)/float64(time.Millisecond), float64(a.FixedParts.HeadReadback)/float64(time.Millisecond), float64(a.FixedParts.MapPersist)/float64(time.Millisecond), float64(a.FixedParts.Other)/float64(time.Millisecond), float64(a.TailEstimate)/float64(time.Millisecond), float64(a.DeclaredFreeze)/float64(time.Millisecond), a.Error)
		}
		log.Printf("durable: pre-copy volume=%s attempts=%d measurement_rounds=%d samples_at_start=%d tail=%d rate=%.0f sample_age=%s fixed=%s estimate=%s frozen=%t reason=%s err=%v", volumeID, r.Precopy.Attempts, r.Precopy.MeasurementRounds, r.Precopy.SamplesAtStart, r.Precopy.TailBytes, r.Precopy.BytesPerSecond, r.Precopy.SampleAge, r.Precopy.Fixed, r.Precopy.Estimate, r.Precopy.Frozen, r.Precopy.Reason, err)
		if err == nil {
			if !start.IsZero() && !r.Precopy.IsReplay() {
				elapsed := time.Since(start)
				if !guestFrozen {
					elapsed += r.Precopy.BarrierBeforeFreeze
				}
				r.Precopy.Finish(elapsed, 0, false)
				if recorder, ok := layer.(interface{ RememberDetachReport(storage.PrecopyReport) }); ok {
					recorder.RememberDetachReport(r.Precopy)
				}
			}
			return r, h.storage.NextLSN() - 1, nil
		}
		if !r.Precopy.Frozen {
			p.mu.Lock()
			active := !p.closed && h.chunk == layer
			if active {
				p.startChunkLoop(volumeID, h, layer)
			}
			p.mu.Unlock()
			// No final freeze occurred: clear only this still-serving attempt's
			// fast-poll token. A prior stopped/unknown detach must remain pending.
			if active && !h.chunkDetach && h.backend.operational.Load() && !layer.Fenced() && resumed != nil {
				resumed()
			}
			return r, 0, err
		}
	} else {
		beginFreeze()
		if plain {
			if err := h.backend.stopPlainDetachIfIdle(); err != nil {
				return r, 0, err
			}
		}
		if trace := p.testDetachTrace; trace != nil {
			deadline := start.Add(freeze * 3 / 4)
			if plain {
				deadline, _ = cutCtx.Deadline()
			}
			trace("cut", deadline)
		}
		h.chunkDetach = true
		notifyDetach()
		if stop := p.testDetachStopIO; stop != nil {
			err = stop(cutCtx)
		} else {
			err = h.backend.StopIO(cutCtx, "chunk detach: I/O stopped until a new attach")
		}
		if err == nil {
			stopIOReturned = time.Now()
			stopIOBegan = h.backend.StopFlipAt()
		}
		if err == nil {
			p.stopChunkLoop(h)
			if r, err = layer.Detach(hostlimit.WithClass(cutCtx, hostlimit.Urgent)); err == nil {
				return r, h.storage.NextLSN() - 1, nil
			}
		}
	}
	err = errors.Join(err, context.Cause(cutCtx))
	// Every failure, a failed drain included, is settled before anything
	// resumes: an earlier detach that applied, an unresolved detach CAS or a
	// fenced layer must never resume serving. The settlement keeps the rest
	// of the freeze budget even when the caller's context is gone.
	sctx, scancel := context.WithCancel(cutCtx)
	if !plain || !settleDeadline.IsZero() { // the reserved settlement budget
		scancel()
		sctx, scancel = context.WithDeadline(context.WithoutCancel(cutCtx), settleDeadline)
	}
	defer scancel()
	if trace := p.testDetachTrace; trace != nil {
		dl, _ := sctx.Deadline()
		trace("settle", dl)
	}
	var how storage.DetachSettlement
	var dr storage.ChunkCutResult
	var serr error
	if h.layoutHead != nil {
		if remote, ok := h.layoutRemote.(layoutStopRemote); ok {
			how, dr, serr = settleLayoutStop(sctx, remote, h.layoutHolder)
		} else {
			serr = errors.New("durable: layout remote cannot settle its open stop session")
		}
	} else {
		how, dr, serr = layer.SettleDetach(sctx)
	}

	if precopy {
		attempts := countCAS() - casAtFreeze
		extra := uint64(0)
		if attempts > 0 {
			extra = attempts - 1
		}
		elapsed := time.Since(start)
		if !guestFrozen {
			elapsed += r.Precopy.BarrierBeforeFreeze
		}
		r.Precopy.Finish(elapsed, extra, true)
		log.Printf("durable: pre-copy settlement volume=%s elapsed=%s extra_cas=%d declared_worst=%s latency_gate_failed=%t outcome=%v err=%v", volumeID, r.Precopy.FreezeElapsed, extra, r.Precopy.DeclaredWorst, r.Precopy.LatencyGateFailed, how, serr)
		dr.Precopy = r.Precopy
		if recorder, ok := layer.(interface{ RememberDetachReport(storage.PrecopyReport) }); ok {
			recorder.RememberDetachReport(r.Precopy)
		}
	}
	switch {
	case serr != nil:
		h.backend.SetOperational(false, "chunk detach settlement waiting for filer: "+serr.Error())
		p.retryUnknownDetach(volumeID, h, layer, resumed)
		return storage.ChunkCutResult{}, 0, fmt.Errorf("%w: %w (settle: %w)", ErrDetachOutcomeUnknown, err, serr)
	case how == storage.DetachApplied:
		return dr, h.storage.NextLSN() - 1, nil
	case how == storage.DetachFenced:
		return storage.ChunkCutResult{}, 0, fmt.Errorf("durable: detach of %s: HEAD belongs to a newer epoch or another holder; I/O stays stopped: %w: %w", volumeID, storage.ErrChunkLayerFenced, err)
	default:
		return storage.ChunkCutResult{}, 0, p.resumeAfterDetach(volumeID, h, layer, err, resumed)
	}
}

// retryUnknownDetach owns one stopped volume until the filer can decide the
// outcome. It never infers an abort from time passing: only the existing
// conditional abort and HEAD read may allow serving again.
func (p *DurableProvider) retryUnknownDetach(volumeID string, h *volHandle, layer storage.ChunkLayer, resumed func()) {
	if h.settling { // attachMu is held by detachVolume
		return
	}
	p.mu.Lock()
	if p.closed || h.chunk != layer {
		p.mu.Unlock()
		return
	}
	h.settling = true
	p.inflight.Add(1) // under p.mu, before Close can join
	p.mu.Unlock()
	go func() {
		defer p.inflight.Done()
		defer func() {
			h.attachMu.Lock()
			h.settling = false
			h.attachMu.Unlock()
		}()
		backoff := 100 * time.Millisecond
		for {
			select {
			case <-p.closeCtx.Done():
				return
			case <-time.After(backoff):
			}
			h.attachMu.Lock()
			p.mu.Lock()
			active := !p.closed && h.chunk == layer && h.chunkDetach
			p.mu.Unlock()
			if !active {
				h.attachMu.Unlock()
				return
			}
			ctx, cancel := context.WithTimeout(p.closeCtx, 2*time.Second)
			var how storage.DetachSettlement
			var err error
			if h.layoutHead != nil {
				if remote, ok := h.layoutRemote.(layoutStopRemote); ok {
					how, _, err = settleLayoutStop(ctx, remote, h.layoutHolder)
				} else {
					err = errors.New("durable: layout remote cannot settle its open stop session")
				}
			} else {
				how, _, err = layer.SettleDetach(ctx)
			}
			cancel()
			// A completed read-back of this holder's HEAD is one step; a foreign
			// HEAD (fenced) is terminal and renews nothing (CutTime r8c).
			if err == nil && how != storage.DetachFenced {
				h.readBacks.Add(1)
			}
			switch {
			case err == nil && how == storage.DetachApplied:
				log.Printf("durable: unknown stop of volume=%s resolved: detached", volumeID)
				h.attachMu.Unlock()
				return
			case err == nil && how == storage.DetachFenced:
				log.Printf("durable: unknown stop of volume=%s resolved: fenced", volumeID)
				h.attachMu.Unlock()
				return
			case err == nil && how == storage.DetachNotPublished:
				if e := p.resumeAfterDetach(volumeID, h, layer, ErrDetachOutcomeUnknown, resumed); e != nil {
					log.Printf("durable: unknown stop of volume=%s resolved: %v", volumeID, e)
				}
				h.attachMu.Unlock()
				return
			}
			if err != nil {
				h.backend.SetOperational(false, "chunk detach settlement waiting for filer: "+err.Error())
				log.Printf("durable: unknown stop of volume=%s waiting for filer: %v", volumeID, err)
			}
			h.attachMu.Unlock()
			backoff = min(backoff*2, 2*time.Second)
		}
	}()
}

const (
	defaultDetachFreezeTimeout = 20 * time.Second
	detachFreezeTarget         = 5 * time.Second
	// plainSettleReserve: a plain detach's settlement (a conditional abort
	// and a HEAD read, each a 2 s HEAD operation), kept inside the caller's
	// bound, at most a quarter of it.
	plainSettleReserve = 4 * time.Second
)

// resumeAfterDetach undoes a detach that provably did not happen: the
// periodic cuts restart, the stop is lifted, and the volume serves again.
// Only then is resumed (if set) called. The caller holds h.attachMu.
func (p *DurableProvider) resumeAfterDetach(volumeID string, h *volHandle, layer storage.ChunkLayer, cause error, resumed func()) error {
	if h.layoutHead != nil {
		// The layout stop settlement aborted the detach's session and found
		// HEAD live at this holder's claim: the detach is reported aborted,
		// so the layer must not propose it again later (its next proposal
		// adopts what the detach uploaded, and a stale detach would land).
		layer.ForgetAbortedDetach()
	}
	p.mu.Lock()
	closed := p.closed || h.chunk != layer
	if !closed {
		p.startChunkLoop(volumeID, h, layer)
	}
	p.mu.Unlock()
	if closed { // a concurrent Close or detach of the layer owns the volume now
		return fmt.Errorf("durable: detach of %s aborted while the provider closed: %w", volumeID, cause)
	}
	h.chunkDetach = false
	h.backend.SetOperational(true, "chunk detach aborted: serving resumed")
	if resumed != nil {
		resumed()
	}
	log.Printf("durable: detach of volume=%s aborted, nothing published; serving resumed: %v", volumeID, cause)
	return fmt.Errorf("%w: %w", ErrDetachAborted, cause)
}

// publishSettledHook adapts ChunkOnPublishSettled to one volume's layer.
func (p *DurableProvider) publishSettledHook(volumeID string) func(context.Context, storage.ChunkHead, storage.ChunkHead) {
	hook := p.cfg.ChunkOnPublishSettled
	if hook == nil {
		return nil
	}
	return func(ctx context.Context, prev, next storage.ChunkHead) { hook(ctx, volumeID, prev, next) }
}

// cutWaitSlot publishes the automatic-cut timer's host slot waits to
// status. A nil slot records nothing. A wait is recorded with the layer's
// CutSeq it started under, so any later successful cut ends it in status,
// also one made after the timer stopped (a detach's seal).
type cutWaitSlot struct {
	mu      sync.Mutex
	st      CutScheduleStatus
	waitSeq uint64
}

func (w *cutWaitSlot) record(s cutSchedule, ticket *hostlimit.Ticket) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	st := CutScheduleStatus{HostSlotWaits: s.slotWaits, CutYields: s.yields, TicketDropReason: w.st.TicketDropReason}
	if !s.slotWaitSince.IsZero() {
		st.HostSlotWaitSinceNs = s.slotWaitSince.UnixNano()
	}
	if ticket != nil {
		st.TicketDueHostNs = ticket.Due()
		st.TicketsSkipped = ticket.Skipped()
	}
	w.st, w.waitSeq = st, s.seenSeq
}

// dropped records why the timer's ticket was given up ("" for the normal
// end of a wait: admitted, or a cut succeeded).
func (w *cutWaitSlot) dropped(reason string) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.st.TicketDueHostNs, w.st.TicketsSkipped = 0, 0
	if reason != "" {
		w.st.TicketDropReason = reason
	}
}

// status is the recorded state as of the layer's current CutSeq.
func (w *cutWaitSlot) status(cutSeq uint64) CutScheduleStatus {
	w.mu.Lock()
	defer w.mu.Unlock()
	st := w.st
	if st.HostSlotWaitSinceNs != 0 && cutSeq != w.waitSeq {
		st.HostSlotWaitSinceNs = 0
	}
	return st
}

// clearLocalFresh durably clears the local root's Fresh before the volume
// serves (a test replaces it to fail the descriptor's sync).
var clearLocalFresh = func(ws *storage.WALStore, id string) error { return ws.SetLayoutIdentity(id, false) }
