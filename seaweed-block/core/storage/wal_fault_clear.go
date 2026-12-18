package storage

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
)

// The operator clear of a WAL fault: the lock (C1/C2), the check (C3), the
// marker persisted and re-synced before the first mutation (C4), the store
// identity check before any resumed mutation, the record's phases (C9), the
// sync, cache drop and recovery (C5/C6), the target generation persisted
// before any generation mutation, the identity-generation bump through the
// descriptor's intent cell, and the finish (bumped -> quiesced ->
// revalidated -> undirty -> unlinked -> synced). Any failure keeps the marker,
// so the volume stays refused (fail-closed).

// errClearNotImplemented is no longer returned by the product code; a test
// double injects it to check that a refused generation read changes nothing.
var errClearNotImplemented = errors.New("storage: the WAL fault clear's generation bump is not implemented yet (waits for the FORMATS decision)")

var (
	// ErrLockedByClear: the store's lock is held by an operator clear.
	ErrLockedByClear = errors.New("storage: the volume is locked by an operator clear of a WAL fault")
	// ErrExportRevalidation: at the clear's finish, the store's durable
	// generation is not the one the clear bumped to.
	ErrExportRevalidation = errors.New("storage: the clear's export revalidation failed: the store's generation is not the bumped one")
	// ErrStaleExportGeneration: an export at a generation other than the
	// store's durable one.
	ErrStaleExportGeneration = errors.New("storage: export at a stale identity generation")
	// ErrClearRecordMismatch: a resumed clear's record names another store or
	// a generation it did not expect.
	ErrClearRecordMismatch = errors.New("storage: the clear record does not match the store")
	// ErrClearOutcomeUncertain: the clear's cleared record was renamed over
	// the marker but its directory sync failed: the clear may or may not
	// survive a crash. A rerun is idempotent.
	ErrClearOutcomeUncertain = errors.New("storage: clear: the cleared record is in place but not durable: the outcome is uncertain: run the clear again")
	// ErrClearSameBoot: the clear runs in the boot of the last potential
	// mutation (declared; not returned yet).
	// The operational cost: a clear's own Recover writes,
	// so a clear interrupted after its recovery has made this boot the last
	// mutation's boot, and it needs one more reboot before it resumes.
	ErrClearSameBoot = errors.New("storage: clear: this is the boot of the store's last potential mutation: reboot the host, then clear (a clear interrupted after its recovery needs one more reboot before it resumes)")
)

// The clear record's phases (in the fault marker). "" is a fault the serving
// side recorded, before any clear.
const (
	clearPhaseLocked    = "locked"
	clearPhaseRecovered = "recovered"
	clearPhaseBumped    = "bumped"
	// clearPhaseCleared: the record a completed clear publishes over the
	// fault marker (it names the store and its new identity generation).
	clearPhaseCleared = "cleared"
)

// ClearFaultOptions selects the store and its marker directory. The unexported
// fields are test seams.
type ClearFaultOptions struct {
	MarkerDir string
	StorePath string

	syncStoreForTest                  func() error
	duringClearForTest                func() error
	beforeFirstDestructiveStepForTest func() error
	betweenBumpAndFinishForTest       func() error
	afterStoreBumpBeforePhaseForTest  func() error
	markerSyncForTest                 func(step string) error
	// recoveryStoreForTest sees the clear's store before its Recover (to set
	// that store's own seams); afterRecoverForTest after a successful one.
	recoveryStoreForTest func(s *WALStore)
	afterRecoverForTest  func(s *WALStore) error
	// finishStepForTest sees each finalization step after it completes
	// ("bumped", "quiesced", "revalidated", "undirty", "unlinked", "synced");
	// an error fails the clear there. Failures OF an operation are injected
	// through the operation seams below.
	finishStepForTest func(step string) error
}

// The identity-generation bump and its revalidation are SEAMS that fail
// closed: where the generation lives follows (D)/D2 from the
// model. The product build refuses at the bump, so the clear never removes a
// mark. Tests replace them with a double to prove the finish's order.
var (
	clearBumpGeneration       = bumpClearGeneration
	clearRevalidateGeneration = revalidateClearGeneration
	// clearPairGeneration puts the bumped generation in both durable slots
	// (a seam with the bump: a double of the bump pairs nothing on the media).
	clearPairGeneration = pairClearGeneration
	// clearSelectedGeneration reads the generation of the selected descriptor
	// (GenStore=descriptor).
	clearSelectedGeneration = func(s *WALStore) (uint64, error) {
		if s == nil || s.v3 == nil {
			return 0, errors.New("storage: the identity generation needs a v3 store")
		}
		return s.v3.pub.current().ClearGeneration, nil
	}
)

// bumpClearGeneration publishes rec.TgtG as the identity generation through
// the bracketed publisher (PubBegin/PubSlotWrite/
// PubRetire). It reconciles a resume: a store already AT the target (a death
// between the durable bump and the bumped record) is not bumped again; only
// a store exactly one below is bumped; anything else is refused.
func bumpClearGeneration(s *WALStore, rec *faultRecord) error {
	cur, err := clearSelectedGeneration(s)
	if err != nil {
		return err
	}
	switch {
	case rec.TgtG == 0:
		return fmt.Errorf("%w: no target generation", ErrClearRecordMismatch)
	case cur == rec.TgtG:
		return nil // the durable bump already landed
	case cur+1 != rec.TgtG:
		return fmt.Errorf("%w: the store's generation is %d, the record expects %d or %d", ErrClearRecordMismatch, cur, rec.TgtG-1, rec.TgtG)
	}
	if _, err := s.v3.pub.publish(nil, nil, func(n *descriptorV3) error {
		n.ClearGeneration = rec.TgtG
		return nil
	}); err != nil {
		return fmt.Errorf("storage: clear: publish the identity generation %d: %w", rec.TgtG, err)
	}
	return nil
}

// pairClearGeneration makes both durable slots carry rec.TgtG: if the slot
// that is not current lacks it, the current descriptor is published once more
// (a publication writes the other slot), then both slots are re-read from the
// media and must decode at rec.TgtG.
func pairClearGeneration(s *WALStore, rec *faultRecord) error {
	if s == nil || s.v3 == nil || s.v3.pub == nil {
		return errors.New("storage: clear: pairing the generation needs a v3 store")
	}
	both := func() (bool, error) {
		for _, off := range []int64{slotAOffsetV3, slotBOffsetV3} {
			b := make([]byte, slotSizeV3)
			if _, err := s.fd.ReadAt(b, off); err != nil {
				return false, err
			}
			d, err := decodeSlotV3(b, s.v3.pub.accept)
			if err != nil || d.ClearGeneration != rec.TgtG {
				return false, nil
			}
		}
		return true, nil
	}
	ok, err := both()
	if err != nil {
		return fmt.Errorf("storage: clear: read the slots to pair the generation: %w", err)
	}
	if ok {
		return nil
	}
	if _, err := s.v3.pub.publish(nil, nil, func(*descriptorV3) error { return nil }); err != nil {
		return fmt.Errorf("storage: clear: publish the generation %d into the other slot: %w", rec.TgtG, err)
	}
	if ok, err = both(); err != nil || !ok {
		return fmt.Errorf("%w: after pairing, the slots do not both carry generation %d (%v)", ErrClearRecordMismatch, rec.TgtG, err)
	}
	return nil
}

// revalidateClearGeneration re-reads the DURABLE descriptor through the
// store's own (locked) descriptor, under the cell rule, and requires its
// identity generation to be the record's target. A generation that is not
// the target (a stale republish included) refuses: ErrExportRevalidation and
// ErrClearRecordMismatch.
func revalidateClearGeneration(s *WALStore, rec *faultRecord) error {
	if s == nil || s.v3 == nil {
		return errors.New("storage: the identity generation needs a v3 store")
	}
	g, err := durableClearGeneration(s.fd, s.v3.pub.accept)
	if err != nil {
		return fmt.Errorf("%w: %w: read the durable generation: %w", ErrExportRevalidation, ErrClearRecordMismatch, err)
	}
	if g != rec.TgtG {
		return fmt.Errorf("%w: %w: the durable generation is %d, the target %d", ErrExportRevalidation, ErrClearRecordMismatch, g, rec.TgtG)
	}
	return nil
}

// durableClearGeneration selects the durable descriptor from f's two slots
// under the (D) cell rule (one verified boot read; a current-boot intent
// excludes its destination) and returns its identity generation.
func durableClearGeneration(f *os.File, accept slotImplAcceptor) (uint64, error) {
	a, b := make([]byte, slotSizeV3), make([]byte, slotSizeV3)
	if _, err := f.ReadAt(a, slotAOffsetV3); err != nil {
		return 0, err
	}
	if _, err := f.ReadAt(b, slotBOffsetV3); err != nil {
		return 0, err
	}
	d, id, err := selectSlotV3(a, b, accept)
	if err != nil {
		return 0, err
	}
	otherRaw := b
	if id == slotB {
		otherRaw = a
	}
	var other *descriptorV3
	if od, e := decodeSlotV3(otherRaw, accept); e == nil && od.MigrationPhase == MigrationNormal {
		other = &od
	}
	boot, bootErr := cellBootIdentity()
	if d, _, _, _, err = intentCellOpenRule(f, d, id, other, slotFenced(otherRaw, accept), boot, bootErr); err != nil {
		return 0, err
	}
	return d.ClearGeneration, nil
}

// The finish's real operations, as seams so a test fails the operation itself
// (its returned error), not a hook after it.
var (
	clearFinishDirSync = syncDir
	clearQuiesceSync   = func(s *WALStore) error { _, err := s.Sync(); return err }
)

// ClearFaultResult reports whether a fault was cleared (false: nothing to
// clear, an idempotent no-op).
type ClearFaultResult struct {
	Cleared bool
	// Converted: a dirty mark of this boot was recorded as a fault (no store
	// work); reboot the host, then clear (declared; not set yet).
	Converted bool
	// AlreadyCleared: the marker already held this store's cleared record at
	// its current generation (a completed clear, or one whose outcome was
	// uncertain); the record was published durably again, nothing else
	// changed. Cleared stays false: this run cleared nothing.
	AlreadyCleared bool
}

// ClearFault clears a store's WAL fault. It holds the store's flock (the one
// every open takes) for its whole run, so no holder serves meanwhile.
func ClearFault(opts ClearFaultOptions) (ClearFaultResult, error) {
	opts.MarkerDir = resolvedMarkerDir(opts.MarkerDir) // the store's pinned, resolved marker path
	if opts.MarkerDir == "" || opts.StorePath == "" {
		return ClearFaultResult{}, errors.New("storage: ClearFault needs a marker directory and a store path")
	}
	f, err := os.OpenFile(opts.StorePath, os.O_RDWR, 0)
	if err != nil {
		return ClearFaultResult{}, fmt.Errorf("storage: clear: open %s: %w", opts.StorePath, err)
	}
	owned := true // f is closed here unless a recovered store took it over
	defer func() {
		if owned {
			_ = f.Close()
		}
	}()
	// C1/C2: the holder's own flock, on every run (a resume included). A live
	// holder keeps it, so a clear cannot run while the volume serves.
	if err := LockWALStoreFile(f); err != nil {
		return ClearFaultResult{}, err
	}

	// C3: proceed only with a fault indication, under the lock.
	markerPath := FaultMarkerPath(opts.MarkerDir, opts.StorePath)
	mst, mrec, err := readMarkerState(opts.MarkerDir, opts.StorePath, f)
	if err != nil {
		// Unreadable, malformed, or a cleared record of another store or
		// generation: refused, nothing changed.
		return ClearFaultResult{}, err
	}
	marked := mst == markerFault
	dirty, err := dirtyMarkOfThisBoot(opts.MarkerDir, opts.StorePath)
	if err != nil {
		return ClearFaultResult{}, err
	}
	if mst == markerCleared && !dirty {
		// A completed clear (its record names this store at its current
		// generation): a rerun, after an uncertain outcome included, publishes
		// the SAME record durably again and changes nothing else.
		if err := writeFaultRecord(markerPath, mrec); err != nil {
			if errors.Is(err, errDurableRenamedNotSynced) {
				return ClearFaultResult{}, fmt.Errorf("%w: %w", ErrClearOutcomeUncertain, err)
			}
			return ClearFaultResult{}, fmt.Errorf("storage: clear: re-publish the cleared record: %w", err)
		}
		return ClearFaultResult{AlreadyCleared: true}, nil
	}
	if !marked && !dirty {
		// No fault record, and no dirty mark of this boot (a stale one is no
		// fault indication): an idempotent no-op (ClearNoop).
		return ClearFaultResult{Cleared: false}, nil
	}

	if !marked {
		// Convert: a dirty mark of THIS boot and no fault record. The
		// page cache of this boot may hold failed-visible bytes, so no store
		// work runs here: the mark is durably recorded as a fault of this boot,
		// and the clear runs after a reboot. A failed conversion does no work.
		cur, err := currentBootID()
		if err != nil {
			return ClearFaultResult{}, err
		}
		// Only the store's UUID is read (immutable; equal in both slots when
		// both decode), never its tail or frontier: no decision here rests on
		// bytes this boot's cache may hold.
		uuid, err := storeIdentityAt(f)
		if err != nil {
			return ClearFaultResult{}, fmt.Errorf("storage: clear: read the store's identity: %w", err)
		}
		conv := faultRecord{Version: 1, StorePath: opts.StorePath, StoreUUID: hex.EncodeToString(uuid[:]),
			OrigBoot: cur, LastBoot: cur, Reason: "a process stopped with unflushed writes (dirty mark of this boot)"}
		if err := writeFaultRecord(markerPath, conv); err != nil {
			return ClearFaultResult{}, fmt.Errorf("storage: clear: record the dirty mark as a fault: %w", err)
		}
		if err := resyncMarker(markerPath, opts.markerSyncForTest); err != nil {
			return ClearFaultResult{}, fmt.Errorf("storage: clear: re-sync the converted fault record: %w", err)
		}
		return ClearFaultResult{Converted: true}, nil
	}
	rec, err := readFaultRecord(markerPath)
	if err != nil {
		return ClearFaultResult{}, err
	}
	if rec.Version != 1 {
		return ClearFaultResult{}, fmt.Errorf("%w: the marker's record version is %d", ErrClearRecordMismatch, rec.Version)
	}

	// C7 (B): the boot binding. A known, well-formed binding and a
	// trusted current boot, or refuse (RefuseUnknown); the current boot must
	// differ from the LAST boot that may have mutated the store, since only
	// that boot's page cache can hold failed-visible bytes (RefuseSameBoot).
	cur, err := currentBootID()
	if err != nil {
		return ClearFaultResult{}, err
	}
	if !validBootID(rec.OrigBoot) || !validBootID(rec.LastBoot) {
		return ClearFaultResult{}, fmt.Errorf("%w: the fault record's boot binding (original %q, last %q)", ErrBootIdentityUnknown, rec.OrigBoot, rec.LastBoot)
	}
	if cur == rec.LastBoot {
		return ClearFaultResult{}, fmt.Errorf("%w (boot %s)", ErrClearSameBoot, cur)
	}

	// The store's identity, read-only, before any mutation (after the boot
	// checks, so damaged slots cannot mask a same-boot refusal).
	uuid, err := storeIdentityAt(f)
	if err != nil {
		return ClearFaultResult{}, fmt.Errorf("storage: clear: read the store's identity: %w", err)
	}
	// A record in a clear phase is a resume: it must name a known phase
	// and THIS store, by a non-empty UUID, before it is rewritten.
	if rec.Phase != "" {
		switch rec.Phase {
		case clearPhaseLocked, clearPhaseRecovered, clearPhaseBumped:
		default:
			return ClearFaultResult{}, fmt.Errorf("%w: unknown clear phase %q", ErrClearRecordMismatch, rec.Phase)
		}
		if rec.StoreUUID == "" {
			return ClearFaultResult{}, fmt.Errorf("%w: the clear record (phase %s) names no store", ErrClearRecordMismatch, rec.Phase)
		}
	}
	if rec.StoreUUID != "" && rec.StoreUUID != hex.EncodeToString(uuid[:]) {
		return ClearFaultResult{}, fmt.Errorf("%w: the marker names store %s, the file at %s is store %s",
			ErrClearRecordMismatch, rec.StoreUUID, opts.StorePath, hex.EncodeToString(uuid[:]))
	}
	rec.StoreUUID = hex.EncodeToString(uuid[:])

	// Arm, then C4: the record names this boot as the last potentially
	// mutating one, durably (written, then file and directory synced),
	// before the first mutation, on every attempt (a resume included). A
	// failed arm refuses with no store work.
	rec.LastBoot = cur
	if rec.Phase == "" {
		rec.Phase = clearPhaseLocked
	}
	if err := writeFaultRecord(markerPath, rec); err != nil {
		return ClearFaultResult{}, fmt.Errorf("storage: clear: persist the fault marker: %w", err)
	}
	if err := resyncMarker(markerPath, opts.markerSyncForTest); err != nil {
		return ClearFaultResult{}, fmt.Errorf("storage: clear: re-sync the fault marker: %w", err)
	}
	if h := opts.duringClearForTest; h != nil {
		if err := h(); err != nil {
			return ClearFaultResult{}, err
		}
	}
	if h := opts.beforeFirstDestructiveStepForTest; h != nil {
		if err := h(); err != nil {
			return ClearFaultResult{}, err
		}
	}

	// Every attempt (a resume included, after its arm): a fresh sync, the
	// cache-drop advice, then recovery from the media on this locked
	// descriptor, under the chunk holds.
	// C5: a sync through this fresh descriptor. Its error is consumed here,
	// so the marker (already durable) keeps the fault.
	syncStore := f.Sync
	if h := opts.syncStoreForTest; h != nil {
		syncStore = h
	}
	if err := syncStore(); err != nil {
		return ClearFaultResult{}, fmt.Errorf("storage: clear: sync the store: %w", err)
	}
	// C6: the page-cache drop advice (the media guarantee is
	// the reboot, C7 B); then recover on this locked descriptor (recovery
	// decides the durable end and fences the tail).
	if err := dropFileCache(f); err != nil {
		return ClearFaultResult{}, fmt.Errorf("storage: clear: drop the store's page cache: %w", err)
	}
	s, err := openWALStoreV3File(opts.StorePath, f, true, WALStoreOptions{}, nil, false)
	owned = false // the store owns f from here, even on error
	if err != nil {
		return ClearFaultResult{}, fmt.Errorf("storage: clear: open the store: %w", err)
	}
	// From here the store's descriptor (and so the flock) is released only by
	// s.Close, after the last finalization step or on a failure.
	fail := func(err error) (ClearFaultResult, error) {
		_ = s.Close()
		return ClearFaultResult{}, err
	}
	// Recover under the serving path's two chunk holds,
	// installed before Recover: no extent drain until a chunk layer attaches,
	// no BASE retirement. The clear never attaches; both holds stay through
	// its offline close, and the volume serves again only through a normal
	// authorized start. Harmless on a plain store (its WAL records stay for
	// the next start to replay).
	s.DeferBaseRetirementV3()
	s.HoldExtentDrainUntilChunkLayer()
	if h := opts.recoveryStoreForTest; h != nil {
		h(s)
	}
	if _, err := s.Recover(); err != nil {
		return fail(fmt.Errorf("storage: clear: recover from the media: %w", err))
	}
	if h := opts.afterRecoverForTest; h != nil {
		if err := h(s); err != nil {
			return fail(err)
		}
	}
	// The target generation (tgtG; D10): fixed once, at
	// locked->recovered, as selected+1, and persisted in the SAME durable
	// record write as the recovered phase (file and directory synced) before
	// any generation mutation. A resume from recovered or bumped uses the
	// persisted target and never recomputes it; a record without one is not
	// inferred. No refusal here bumps or removes a mark. A refused selected
	// read or an overflow leaves the phase locked. A failed write of the
	// recovered record may still leave it visible (writeDurable renames
	// before its directory sync), with its durability uncertain.
	if rec.Phase == clearPhaseLocked {
		sel, err := clearSelectedGeneration(s)
		if err != nil {
			return fail(err)
		}
		if sel == math.MaxUint64 {
			return fail(fmt.Errorf("%w: the selected generation %d has no next generation", ErrClearRecordMismatch, sel))
		}
		rec.Phase, rec.TgtG = clearPhaseRecovered, sel+1
		if err := writeFaultRecord(markerPath, rec); err != nil {
			return fail(fmt.Errorf("storage: clear: record the recovered phase and its target generation: %w", err))
		}
	} else if rec.TgtG == 0 {
		return fail(fmt.Errorf("%w: phase %s has no target generation", ErrClearRecordMismatch, rec.Phase))
	}
	step := func(name string) error {
		if h := opts.finishStepForTest; h != nil {
			return h(name)
		}
		return nil
	}

	// The finish: bumped -> quiesced -> revalidated -> undirty ->
	// unlinked -> synced, the descriptor (and its flock) kept to the end.
	// Any failure reports no success. Before the unlink the marker is kept;
	// after it, a restore of the marker is ATTEMPTED (it may itself fail).
	// Bump, once: a resume after the RECORDED phase "bumped" does not bump
	// again. A death between a durable bump and that record is a gap the
	// generation design ((D)/D2) must reconcile before another bump. The bump
	// is a seam that fails closed in the product build.
	if rec.Phase != clearPhaseBumped {
		if err := clearBumpGeneration(s, &rec); err != nil {
			return fail(err)
		}
		if h := opts.afterStoreBumpBeforePhaseForTest; h != nil {
			if err := h(); err != nil {
				return fail(err)
			}
		}
		rec.Phase = clearPhaseBumped
		if err := writeFaultRecord(markerPath, rec); err != nil {
			return fail(fmt.Errorf("storage: clear: record the bumped phase: %w", err))
		}
		if err := resyncMarker(markerPath, nil); err != nil {
			return fail(fmt.Errorf("storage: clear: re-sync the bumped phase: %w", err))
		}
	}
	if err := step("bumped"); err != nil {
		return fail(err)
	}
	// Quiesce: everything recovered is synced and the flusher stopped (under
	// the holds it drains nothing), so no later publisher runs.
	if err := clearQuiesceSync(s); err != nil {
		return fail(fmt.Errorf("storage: clear: quiesce: %w", err))
	}
	if s.flusher != nil {
		if err := s.flusher.Stop(); err != nil {
			return fail(fmt.Errorf("storage: clear: quiesce the flusher: %w", err))
		}
	}
	if err := step("quiesced"); err != nil {
		return fail(err)
	}
	// Revalidate under the lock: the same store UUID on the LOCKED descriptor
	// (not path continuity, nor the final wire identity), and the bumped
	// generation (a seam, as the bump).
	if again, err := storeIdentityAt(f); err != nil || hex.EncodeToString(again[:]) != rec.StoreUUID {
		return fail(fmt.Errorf("%w: revalidation: the store at %s is no longer %s (%v)", ErrClearRecordMismatch, opts.StorePath, rec.StoreUUID, err))
	}
	// betweenBumpAndFinishForTest runs after the quiesce (whose Sync may
	// republish the in-memory descriptor), right before the revalidation
	// reads the DURABLE generation: what it changes on the media is what the
	// revalidation must see.
	if h := opts.betweenBumpAndFinishForTest; h != nil {
		if err := h(); err != nil {
			return fail(err)
		}
	}
	if err := clearRevalidateGeneration(s, &rec); err != nil {
		return fail(err)
	}
	// Pair: the new generation in BOTH slots before any mark goes. One slot
	// alone leaves the other a descriptor of the old generation, which an
	// older binary (whose reserved bytes the generation occupies) would select
	// instead of refusing the store.
	if err := clearPairGeneration(s, &rec); err != nil {
		return fail(err)
	}
	if err := step("revalidated"); err != nil {
		return fail(err)
	}
	// The dirty mark goes first, durably; the marker last.
	dirtyPath := DirtyMarkPath(opts.MarkerDir, opts.StorePath)
	if err := os.Remove(dirtyPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fail(fmt.Errorf("storage: clear: remove the dirty mark: %w", err))
	}
	if err := clearFinishDirSync(dirOf(dirtyPath)); err != nil {
		return fail(fmt.Errorf("storage: clear: sync after the dirty mark's removal: %w", err))
	}
	if err := step("undirty"); err != nil {
		return fail(err)
	}
	// Publish the CLEARED record over the marker by one atomic rename: the
	// file never disappears, so there is no moment without fault evidence and
	// nothing to restore. It names this store and the generation both slots
	// now carry (paired above), and is published only after the dirty mark's
	// removal is synced. Before the rename the marker is unchanged (the fault
	// stands; a rerun resumes from the bumped phase). After the rename, a
	// failed directory sync is an uncertain outcome: a crash may bring the
	// fault record back, and a rerun is idempotent either way.
	cleared := rec
	cleared.Phase = clearPhaseCleared
	cleared.StoreUUID = hex.EncodeToString(uuid[:])
	if err := writeFaultRecord(markerPath, cleared); err != nil {
		if errors.Is(err, errDurableRenamedNotSynced) {
			return fail(fmt.Errorf("%w: %w", ErrClearOutcomeUncertain, err))
		}
		return fail(fmt.Errorf("storage: clear: publish the cleared record: %w", err))
	}
	if err := step("published"); err != nil {
		// The cleared record is durable: the clear has completed.
		_ = s.Close()
		return ClearFaultResult{Cleared: true}, fmt.Errorf("storage: clear: after the cleared record was published (the clear completed): %w", err)
	}
	// Only now is the descriptor (and its flock) released.
	if err := s.Close(); err != nil {
		return ClearFaultResult{Cleared: true}, fmt.Errorf("storage: clear: close after the finish (the clear completed): %w", err)
	}
	return ClearFaultResult{Cleared: true}, nil
}

// resyncMarker fsyncs the marker file, then its directory; step reports each
// successful sync to the test seam, which may fail it.
func resyncMarker(path string, step func(string) error) error {
	fh, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	err = fh.Sync()
	if cerr := fh.Close(); err == nil {
		err = cerr
	}
	if err == nil && step != nil {
		err = step("file")
	}
	if err != nil {
		return err
	}
	if err := syncDir(dirOf(path)); err != nil {
		return err
	}
	if step != nil {
		return step("dir")
	}
	return nil
}

func dirOf(path string) string {
	i := strings.LastIndexAny(path, `/\`)
	if i < 0 {
		return "."
	}
	return path[:i]
}

func readFaultRecord(path string) (faultRecord, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return faultRecord{}, fmt.Errorf("storage: read the fault marker %s: %w", path, err)
	}
	var rec faultRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return faultRecord{}, fmt.Errorf("%w: the fault marker %s cannot be read: %v", ErrClearRecordMismatch, path, err)
	}
	return rec, nil
}

func writeFaultRecord(path string, rec faultRecord) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return writeDurable(path, data)
}

// storeIdentityAt reads the store's descriptor UUID through the same A/B slot
// selector as open, read-only.
func storeIdentityAt(r io.ReaderAt) ([16]byte, error) {
	a, b := make([]byte, slotSizeV3), make([]byte, slotSizeV3)
	if _, err := r.ReadAt(a, slotAOffsetV3); err != nil {
		return [16]byte{}, err
	}
	if _, err := r.ReadAt(b, slotBOffsetV3); err != nil {
		return [16]byte{}, err
	}
	d, _, err := selectSlotV3(a, b, nil)
	if err != nil {
		return [16]byte{}, err
	}
	return d.UUID, nil
}

// StoreIdentity is the store's durable identity: its descriptor UUID.
func StoreIdentity(path string) ([16]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return [16]byte{}, err
	}
	defer f.Close()
	return storeIdentityAt(f)
}

// ClearRecordPhase is the phase of the clear record in the store's fault
// marker: "" when the marker holds no clear (or there is no marker).
func ClearRecordPhase(markerDir, storePath string) (string, error) {
	present, err := faultMarkerPresent(markerDir, storePath)
	if err != nil || !present {
		return "", err
	}
	rec, err := readFaultRecord(FaultMarkerPath(markerDir, storePath))
	if err != nil {
		return "", err
	}
	if rec.Phase == clearPhaseCleared {
		return "", nil // a completed clear, not a clear in progress
	}
	return rec.Phase, nil
}

// DirtyMarkOfThisBoot reports whether the store's dirty mark exists and was
// written in this boot (a potential mutation of the store in this boot). An
// unreadable boot identity or mark is an error.
func DirtyMarkOfThisBoot(markerDir, storePath string) (bool, error) {
	return dirtyMarkOfThisBoot(markerDir, storePath)
}

// dirtyMarkOfThisBoot reports whether the store's dirty mark exists and was
// written in this boot.
func dirtyMarkOfThisBoot(markerDir, storePath string) (bool, error) {
	raw, err := os.ReadFile(DirtyMarkPath(markerDir, storePath))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	cur, err := currentBootID()
	if err != nil {
		return false, err
	}
	mark := strings.TrimSpace(string(raw))
	if !validBootID(mark) {
		return false, fmt.Errorf("%w: the dirty mark holds %q", ErrBootIdentityUnknown, mark)
	}
	return mark == cur, nil
}

// StoreGeneration is the store's durable identity generation. Waits for the
// FORMATS decision (row C10).
func StoreGeneration(path string) (uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	return durableClearGeneration(f, ossSlotImplAcceptor)
}

// CheckExportGeneration refuses an export at any generation other than the
// store's durable one (ErrStaleExportGeneration).
func CheckExportGeneration(path string, generation uint64) error {
	g, err := StoreGeneration(path)
	if err != nil {
		return err
	}
	if generation != g {
		return fmt.Errorf("%w: export at %d, the store is at %d", ErrStaleExportGeneration, generation, g)
	}
	return nil
}

// setStoreGenerationForTest rewrites the identity generation in both valid
// slots directly (resealed, SlotGen kept): a stale republish, for tests.
func setStoreGenerationForTest(path string, generation uint64) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	for _, off := range []int64{slotAOffsetV3, slotBOffsetV3} {
		raw := make([]byte, slotSizeV3)
		if _, err := f.ReadAt(raw, off); err != nil {
			return err
		}
		d, err := decodeSlotV3(raw, ossSlotImplAcceptor)
		if err != nil {
			continue
		}
		d.ClearGeneration = generation
		if _, err := f.WriteAt(d.encode(), off); err != nil {
			return err
		}
	}
	return f.Sync()
}
