package volume

// /chunk/*: the walstore-chunk control routes on the status listener
// (B9 W2 spec §2.1-§2.2, §3.1-§3.4, §3.6). They are off by default
// (EnableChunkControlEndpoint, flag --chunk-control-endpoint), share the
// listener's loopback rule, take JSON request bodies (POST) or a
// ?volume= query (GET), and answer failures with a typed JSON body
// {"code","message","retryable"}.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/hostlimit"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ChunkControl is what the /chunk/* routes call for the served volume.
type ChunkControl interface {
	// Cut takes one quiesced cut; with minLSN > 0 it fails unless the cut
	// reaches minLSN (MakeRemoteDurable's contract).
	Cut(ctx context.Context, volumeID string, minLSN uint64) (ChunkCutResponse, error)
	ListSnapshots(ctx context.Context, volumeID string, opts chunkstore.ListOptions) ([]chunkstore.SnapshotInfo, string, error)
	DeleteSnapshot(ctx context.Context, volumeID, name string) (string, error)
	// DeleteSnapshotAt deletes the snapshot name only if it is the one
	// recorded at generation gen (an object-named volume's delete).
	DeleteSnapshotAt(ctx context.Context, volumeID, name string, gen uint64) (string, error)
	Detach(ctx context.Context, volumeID string) (ChunkDetachResponse, error)
	// Usage counts snapshots, dependents, and current own/foreign chunks
	// (GET /status/chunk).
	Usage(ctx context.Context, volumeID string) (chunkstore.Usage, error)
}

// ChunkCutResponse is the body of a successful POST /chunk/cut (§3.1).
type ChunkCutResponse struct {
	CutID         string                      `json:"cutID,omitempty"`
	CandidateTail *storage.ChunkCandidateTail `json:"candidateTail,omitempty"`
	VolumeID      string                      `json:"volumeID"`
	CutLSN        uint64                      `json:"cutLSN"`
	HeadGen       uint64                      `json:"headGen"`
	HeadEpoch     uint64                      `json:"headEpoch"`
	Holder        string                      `json:"holder"`
	Noop          bool                        `json:"noop"`
	FullHash      bool                        `json:"fullHash"`
	// Stats are the statistics the chunk layer measured for this cut
	// (§3.1). A zero field is "not measured" or "none" (a Noop cut
	// uploads nothing).
	Stats ChunkCutStatsBody `json:"stats"`
}

// ChunkCutStatsBody is one cut's statistics in the /chunk/cut body. It
// mirrors storage.ChunkCutStats field for field (a test keeps the two in
// step); every duration is in nanoseconds.
type ChunkCutStatsBody struct {
	SyncPhases        storage.SyncPhaseStats `json:"syncPhases"`
	CandidateVisits   int64                  `json:"candidateVisits"`   // chunk indices the barrier's candidate step touched
	PreSyncNs         int64                  `json:"preSyncNs"`         // the sync right before the barrier, outside the pause
	PreSyncRounds     int                    `json:"preSyncRounds"`     // pre-barrier sync passes (the last with flusher extent writes held)
	TailBytes         uint64                 `json:"tailBytes"`         // store-file bytes the pause's own sync flushes
	TailOverBound     bool                   `json:"tailOverBound"`     // the tail was over its bound or the hold was given up (a finding)
	TailCause         string                 `json:"tailCause"`         // why TailOverBound: tail, writer_at_hard_mark or barrier_busy
	PauseCandidateOps int64                  `json:"pauseCandidateOps"` // per-candidate operations done while the guest was paused
	CandidateNs       int64                  `json:"candidateNs"`
	WindowSetupNs     int64                  `json:"windowSetupNs"`
	PublishPrepareNs  int64                  `json:"publishPrepareNs"`
	ManifestNs        int64                  `json:"manifestNs"`
	CommitStateNs     int64                  `json:"commitStateNs"`
	NonPayloadCopyNs  int64                  `json:"nonPayloadCopyNs"`

	PayloadNs          int64  `json:"payloadNs"`
	COWWALReadAttempts uint64 `json:"cowWALReadAttempts"`
	COWLocalReadNs     int64  `json:"cowLocalReadNs"`
	COWSavedChunks     int    `json:"cowSavedChunks"`
	COWSaveNs          int64  `json:"cowSaveNs"`
	COWWaitNs          int64  `json:"cowWaitNs"`
	COWWaitMaxNs       int64  `json:"cowWaitMaxNs"`
	BarrierPauseNs     int64  `json:"barrierPauseNs"`
	BarrierReleaseNs   int64  `json:"barrierReleaseNs"`
	LockWaitNs         int64  `json:"lockWaitNs"`
	DrainNs            int64  `json:"drainNs"`
	CASWriteNs         int64  `json:"casWriteNs"`
	MapPersistNs       int64  `json:"mapPersistNs"`
	HeadReadbackNs     int64  `json:"headReadbackNs"`
	SyncNs             int64  `json:"syncNs"`
	CopyNs             int64  `json:"copyNs"`
	CandidateChunks    int    `json:"candidateChunks"`
	UploadedChunks     int    `json:"uploadedChunks"`
	UploadedBytes      int64  `json:"uploadedBytes"`
	ZeroedChunks       int    `json:"zeroedChunks"`
	UnchangedChunks    int    `json:"unchangedChunks"`
	UploadNs           int64  `json:"uploadNs"`
	CASNs              int64  `json:"casNs"`
	CASResult          string `json:"casResult"`
	TotalNs            int64  `json:"totalNs"`
	StageRounds        int    `json:"stageRounds"`
	StagedChunks       int    `json:"stagedChunks"`
	StagedChunksUsed   int    `json:"stagedChunksUsed"`
	BarrierCopyChunks  int    `json:"barrierCopyChunks"`
	BarrierOverBound   bool   `json:"barrierOverBound"` // always false in production: its bound is set only by legacy test fixtures

	// The attempt's manifest work, counted as each piece completes: HEAD's
	// roots and segments read (the commit check's and any HEAD re-read's), and
	// the roots and segments sent (an object already present sends nothing)
	// with their bytes. ManifestNs is the commit check's share of that time.
	ManifestRootReads     int64 `json:"manifestRootReads"`
	ManifestSegmentReads  int64 `json:"manifestSegmentReads"`
	ManifestRootWrites    int64 `json:"manifestRootWrites"`
	ManifestSegmentWrites int64 `json:"manifestSegmentWrites"`
	ManifestBytesWritten  int64 `json:"manifestBytesWritten"`
}

func cutStatsBody(s storage.ChunkCutStats) ChunkCutStatsBody {
	return ChunkCutStatsBody{
		SyncPhases:        s.SyncPhases,
		CandidateVisits:   s.CandidateVisits,
		PreSyncNs:         s.PreSyncNs,
		PreSyncRounds:     s.PreSyncRounds,
		TailBytes:         s.TailBytes,
		TailOverBound:     s.TailOverBound,
		TailCause:         s.TailCause,
		PauseCandidateOps: s.PauseCandidateOps,
		CandidateNs:       s.CandidateNs,
		WindowSetupNs:     s.WindowSetupNs,
		PublishPrepareNs:  s.PublishPrepareNs,
		ManifestNs:        s.ManifestNs,
		CommitStateNs:     s.CommitStateNs,
		NonPayloadCopyNs:  s.NonPayloadCopyNs,

		PayloadNs:             s.PayloadNs,
		COWWALReadAttempts:    s.COWWALReadAttempts,
		COWLocalReadNs:        s.COWLocalReadNs,
		BarrierPauseNs:        s.BarrierPauseNs,
		BarrierReleaseNs:      s.BarrierReleaseNs,
		LockWaitNs:            s.LockWaitNs,
		DrainNs:               s.DrainNs,
		CASWriteNs:            s.CASWriteNs,
		MapPersistNs:          s.MapPersistNs,
		HeadReadbackNs:        s.HeadReadbackNs,
		SyncNs:                s.SyncNs,
		CopyNs:                s.CopyNs,
		COWSavedChunks:        s.COWSavedChunks,
		COWSaveNs:             s.COWSaveNs,
		COWWaitNs:             s.COWWaitNs,
		COWWaitMaxNs:          s.COWWaitMaxNs,
		CandidateChunks:       s.CandidateChunks,
		UploadedChunks:        s.UploadedChunks,
		UploadedBytes:         s.UploadedBytes,
		ZeroedChunks:          s.ZeroedChunks,
		ManifestRootReads:     s.ManifestRootReads,
		ManifestSegmentReads:  s.ManifestSegmentReads,
		ManifestRootWrites:    s.ManifestRootWrites,
		ManifestSegmentWrites: s.ManifestSegmentWrites,
		ManifestBytesWritten:  s.ManifestBytesWritten,
		UnchangedChunks:       s.UnchangedChunks,
		UploadNs:              s.UploadNs,
		CASNs:                 s.CASNs,
		CASResult:             s.CASResult,
		TotalNs:               s.TotalNs,
		StageRounds:           s.StageRounds,
		StagedChunks:          s.StagedChunks,
		StagedChunksUsed:      s.StagedChunksUsed,
		BarrierCopyChunks:     s.BarrierCopyChunks,
		BarrierOverBound:      s.BarrierOverBound,
	}
}

// ChunkSnapshotRequest is POST /chunk/snapshot's request (§3.2), without
// the volume and the timeout.
type ChunkSnapshotRequest struct {
	Name        string
	RequestID   string
	Labels      map[string]string
	Consistency string
	ExpiresAtNs int64
	Class       string // retention class: "semantic" or "pinned"
}

// ChunkDetachResponse is the body of a successful POST /chunk/detach (§3.6).
type ChunkDetachResponse struct {
	Precopy        *storage.PrecopyReport `json:"precopy,omitempty"`
	VolumeID       string                 `json:"volumeID"`
	CutLSN         uint64                 `json:"cutLSN"`
	HeadGen        uint64                 `json:"headGen"`
	HeadEpoch      uint64                 `json:"headEpoch"`
	LastWrittenLSN uint64                 `json:"lastWrittenLSN"`
	// Sealed: a named volume only: "<id>,<generation>" of the record this
	// holder's own final write made Detached (the version a later start
	// opens); empty when the detach did not seal it.
	Sealed string `json:"sealed,omitempty"`
}

type chunkFrozenRefusalBody struct {
	storage.FrozenBudget
	RemainingFreeze    time.Duration `json:"remainingFreezeNs"`
	GuestFreezeElapsed time.Duration `json:"guestFreezeElapsedNs"`
}

type chunkErrorBody struct {
	CutID  string `json:"cutID,omitempty"`
	Reason string `json:"reason,omitempty"`
	*chunkFrozenRefusalBody
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

// The codes the routes add to the catalog's (B9 §2.2 plus the 2026-11-15
// rulings: awaiting_assignment, reconciling, internal, lsn_behind, and the
// transport errors bad_request, method_not_allowed, forbidden; not_found
// for an unknown /chunk path).
const (
	codeVolumeNotServed    = "volume_not_served"
	codeNotPrimary         = "not_primary"
	codeAwaitingAssignment = "awaiting_assignment"
	codeEpochStale         = "epoch_stale"
	codeBaseInstalling     = "base_installing"
	codeReconciling        = "reconciling"
	codeFenced             = "fenced"
	codeHeadConflict       = "head_conflict"
	codeClosing            = "closing"
	codeDetachAborted      = "detach_aborted" // the detach did not happen; the volume keeps serving here
	codeLSNBehind          = "lsn_behind"
	codeInternal           = "internal"
	codeBadRequest         = "bad_request"
	// Only freeze-option validation before provider admission emits this code.
	codeInvalidFreezeBudget = "invalid_freeze_budget"
	codeMethodNotAllowed    = "method_not_allowed"
	codeForbidden           = "forbidden"
	codeNotFound            = "not_found"
)

const chunkBodyLimit = 64 << 10

// EnableChunkControlEndpoint mounts the /chunk/* routes. Must be called
// BEFORE Start; the routes answer not_chunk_volume until SetChunkControl.
func (s *StatusServer) EnableChunkControlEndpoint() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.chunkEnabled = true
}

// SetChunkControl wires the routes to the volume's chunk control. It may be
// called before or after Start (blockvolume binds the listener before the
// durable provider exists).
func (s *StatusServer) SetChunkControl(c ChunkControl) {
	s.chunkOwnerMu.Lock()
	defer s.chunkOwnerMu.Unlock()
	s.mu.Lock()
	old, _ := s.chunkControl.(*chunkControl)
	s.mu.Unlock()
	next, _ := c.(*chunkControl)
	if old != nil && old != next {
		_ = old.closeSnapshotOperations(context.Background())
	}
	if s.chunkStopping && next != nil {
		_ = next.closeSnapshotOperations(context.Background())
	}
	s.mu.Lock()
	s.chunkControl = c
	s.mu.Unlock()
}
func (s *StatusServer) chunkMux() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/chunk/cut", s.handleChunkCut)
	mux.HandleFunc("/chunk/snapshot", s.handleChunkSnapshot)
	mux.HandleFunc("/chunk/operations", s.handleSnapshotOperationStatus)
	mux.HandleFunc("/chunk/snapshots", s.handleChunkSnapshots)
	mux.HandleFunc("/chunk/snapshot/delete", s.handleChunkSnapshotDelete)
	mux.HandleFunc("/chunk/schedule/now", s.handleChunkScheduleNow)
	mux.HandleFunc("/chunk/detach", s.handleChunkDetach)
	mux.HandleFunc("/chunk/attach", s.handleChunkAttach)
	mux.HandleFunc("/chunk/save", s.handleChunkSave)
	mux.HandleFunc("/chunk/sync", s.handleChunkSync)
	// Any other /chunk path: a typed JSON 404, like every other /chunk
	// error, not net/http's plain-text page.
	mux.HandleFunc("/chunk/", writeChunkNoRoute)
	return mux
}

// codeHostSlotBusy refuses a cut, snapshot or detach because every host
// cut slot is held (retryable).
const codeHostSlotBusy = "host_slot_busy"

// codeInProgress: the upgrade compare pass after a v1.0 store's upgrade has
// not ended; the request is repeated later (the message carries the pass's
// progress; status reports it as Chunk.Stats.UpgradePass).
const codeInProgress = "in_progress"

// Marks the cut route, including its shared admission/decoding errors, so
// every JSON answer identifies the same protocol without an opt-in field.
type cutAPIResponseWriter struct{ http.ResponseWriter }

func cutAPIAnswer(v any) (map[string]json.RawMessage, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	if fields == nil {
		return nil, errors.New("cut answer must be an object")
	}
	version, err := json.Marshal(chunkstore.CutAPIVersion)
	if err != nil {
		return nil, err
	}
	fields["apiVersion"] = version
	return fields, nil
}

func writeChunkJSON(w http.ResponseWriter, status int, v any) {
	if _, cut := w.(cutAPIResponseWriter); cut {
		answer, err := cutAPIAnswer(v)
		if err != nil {
			status = http.StatusInternalServerError
			v = map[string]any{"apiVersion": chunkstore.CutAPIVersion, "code": codeInternal, "message": "encode cut answer", "retryable": false}
		} else {
			v = answer
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeChunkErr(w http.ResponseWriter, status int, code string, retryable bool, format string, a ...any) {
	writeChunkJSON(w, status, chunkErrorBody{Code: code, Message: fmt.Sprintf(format, a...), Retryable: retryable})
}

// writeChunkFailure answers err with its B9 code and HTTP status.
func writeChunkFailure(w http.ResponseWriter, err error) {
	status, code, retryable := chunkErrorCode(err)
	msg := err.Error()
	var ce *chunkstore.CatalogError
	if errors.As(err, &ce) {
		msg = ce.Detail() // the code is in its own field
	}
	body := chunkErrorBody{Code: code, Message: msg, Retryable: retryable}
	var busy *storage.CutBusyError
	if errors.As(err, &busy) {
		body.CutID = busy.CutID
		body.Reason = busy.Reason
	}
	var refusal *storage.FrozenRefusal
	// INV-WS-FREEZE-ACCOUNTING-001: transport observation, never a second forecast.
	if code == "frozen_tail_too_large" && errors.As(err, &refusal) {
		r := refusal.Report
		body.chunkFrozenRefusalBody = &chunkFrozenRefusalBody{FrozenBudget: r.FrozenBudget, RemainingFreeze: r.RemainingFreeze, GuestFreezeElapsed: r.GuestFreezeElapsed}
	}
	writeChunkJSON(w, status, body)
}

// chunkErrorCode maps an operation's error to (HTTP status, code,
// retryable). An unresolved CAS reports outcome_unknown even when the
// attempt was also refused or the re-read failed on the remote; otherwise
// a refused capture reports why it was refused.
func chunkErrorCode(err error) (int, string, bool) {
	var busy *storage.CutBusyError
	if errors.As(err, &busy) {
		return http.StatusConflict, "cut_busy", true
	}
	if errors.Is(err, chunkstore.ErrSnapshotOperationRetired) {
		return http.StatusGone, "operation_retired", false
	}
	if errors.Is(err, chunkstore.ErrSnapshotOperationIncomplete) {
		return http.StatusServiceUnavailable, "operation_incomplete", true
	}
	if errors.Is(err, chunkstore.ErrSnapshotOperationIntent) {
		return http.StatusConflict, "operation_conflict", false
	}
	if errors.Is(err, chunkstore.ErrSnapshotOperationOwner) {
		return http.StatusConflict, codeHeadConflict, true
	}
	var remembered *snapshotOperationRefusal
	if errors.As(err, &remembered) {
		return remembered.status, remembered.code, false
	}
	var ce *chunkstore.CatalogError
	var pass *storage.ErrUpgradePassInProgress
	switch {
	case errors.Is(err, storage.ErrChunkCASOutcomeUnknown):
		// A possibly landed publication cannot be reported as a failed cut,
		// even when its settlement also exhausted the progress window.
		return http.StatusServiceUnavailable, chunkstore.CodeOutcomeUnknown, true
	case errors.Is(err, storage.ErrChunkLayerFenced):
		return http.StatusConflict, codeFenced, false
	case errors.Is(err, chunkstore.ErrNotHolder):
		return http.StatusConflict, "not_holder", false
	case errors.Is(err, chunkstore.ErrNamedVolume):
		// A stated limit, not a fault: the operation is not made on a named volume.
		return http.StatusConflict, "named_volume_unsupported", false
	case errors.Is(err, storage.ErrCutStalled) && !errors.Is(err, storage.ErrChunkRemoteFull):
		return http.StatusServiceUnavailable, "cut_stalled", true
	case errors.As(err, &pass):
		return http.StatusConflict, codeInProgress, true
	case errors.Is(err, durable.ErrPlainDetachBusy):
		return http.StatusConflict, "plain_detach_busy", true
	case errors.Is(err, storage.ErrPrecopyUnknown):
		return http.StatusConflict, "precopy_unknown", true
	case errors.Is(err, storage.ErrPrecopyNotConverged):
		return http.StatusConflict, "precopy_not_converged", true
	case errors.Is(err, durable.ErrDetachAborted) && errors.Is(err, storage.ErrChunkStoreNotSynced):
		// A confirmed abort whose upload was refused for a store rule
		// that does not fsync: nothing was published, the record stays
		// Live and serving resumed; the cause is named, with its cure.
		return http.StatusServiceUnavailable, chunkstore.CodeStoreNotSynced, true
	case errors.Is(err, durable.ErrDetachAborted):
		// Before any cause (a catalog error included): nothing was
		// published and serving resumed here.
		return http.StatusConflict, codeDetachAborted, true
	case errors.Is(err, durable.ErrDetachOutcomeUnknown):
		// Before any cause: the detach may still have landed; I/O stays stopped.
		return http.StatusServiceUnavailable, chunkstore.CodeOutcomeUnknown, true
	case errors.Is(err, layout.ErrSnapshotDeleteNeedsOperation):
		return http.StatusConflict, "snapshot_delete_requires_operation", false
	case errors.Is(err, layout.ErrGeometryMismatch):
		return http.StatusConflict, chunkstore.CodeGeometryMismatch, false
	case errors.Is(err, layout.ErrTooManySnapshots):
		return http.StatusConflict, chunkstore.CodeSnapshotLimit, false
	case errors.Is(err, layout.ErrSnapshotExists):
		return http.StatusConflict, chunkstore.CodeSnapshotExists, false
	case errors.Is(err, layout.ErrHeadAbsent), errors.Is(err, layout.ErrNoSnapshot):
		return http.StatusNotFound, "not_found", false
	case errors.Is(err, layout.ErrHasDependents), errors.Is(err, layout.ErrVolumeDeleting), errors.Is(err, layout.ErrDetached), errors.Is(err, layout.ErrIdentity):
		return http.StatusConflict, "layout_refused", false
	case errors.As(err, &ce):
		return catalogStatus(ce.Code), ce.Code, ce.Retryable
	case errors.Is(err, layout.ErrFormatLevelBelowHeadVersion):
		return http.StatusConflict, "format_level_below_head_version", false
	case errors.Is(err, storage.ErrChunkLSNBehind):
		return http.StatusConflict, codeLSNBehind, false
	case errors.Is(err, durable.ErrChunkAwaitingAuthority):
		return http.StatusConflict, codeAwaitingAssignment, true
	case errors.Is(err, durable.ErrChunkNotPrimary):
		return http.StatusConflict, codeNotPrimary, false
	case errors.Is(err, durable.ErrChunkEpochStale):
		return http.StatusConflict, codeEpochStale, false
	case errors.Is(err, storage.ErrChunkBaseInstalling):
		return http.StatusConflict, codeBaseInstalling, true
	case errors.Is(err, storage.ErrChunkReconciling):
		// HEAD does not move until the dirty set is reconciled; retry.
		return http.StatusConflict, codeReconciling, true
	case errors.Is(err, storage.ErrChunkHeadPrecondition):
		return http.StatusConflict, codeHeadConflict, true
	case errors.Is(err, storage.ErrChunkLayerDetached):
		return http.StatusConflict, codeClosing, false // stays closed until a new attach
	case errors.Is(err, storage.ErrChunkLayerClosed):
		return http.StatusServiceUnavailable, codeClosing, false // the process is shutting down
	case errors.Is(err, errFrozenDetachUnsupported):
		return http.StatusConflict, "frozen_detach_unsupported", false
	case errors.Is(err, storage.ErrInvalidFreezeBudget):
		return http.StatusBadRequest, codeInvalidFreezeBudget, false
	case errors.Is(err, storage.ErrFrozenTailTooLarge):
		return http.StatusConflict, "frozen_tail_too_large", true
	// A named volume's upload refused for a store rule that does not
	// fsync: the refused object was not posted, the record did not switch;
	// once the rule is set, only a cut that commits data clears it (an
	// explicit cut bypasses the hold; an automatic one waits at least the
	// cut timer).
	case errors.Is(err, storage.ErrChunkStoreNotSynced):
		return http.StatusServiceUnavailable, chunkstore.CodeStoreNotSynced, true
	// A local window abort cancels its uploads; that cancellation is not
	// a remote outage. Keep authority and uncertain-publication precedence.
	case errors.Is(err, storage.ErrCutCOWAborted):
		return http.StatusServiceUnavailable, "cut_aborted", true
	// A full store is a remote failure of its own: retrying helps only
	// after capacity is added, so it is told apart from an unreachable one.
	case errors.Is(err, storage.ErrChunkRemoteFull):
		return http.StatusServiceUnavailable, chunkstore.CodeRemoteFull, true
	case errors.Is(err, layout.ErrQueueFull):
		return http.StatusConflict, chunkstore.CodeQueueFull, true
	case errors.Is(err, layout.ErrBusy):
		return http.StatusConflict, "layout_busy", true
	case errors.Is(err, storage.ErrChunkRemoteUnavailable):
		return http.StatusServiceUnavailable, chunkstore.CodeRemoteUnavailable, true
	case errors.Is(err, durable.ErrNotChunkVolume), errors.Is(err, durable.ErrVolumeNotOpen):
		return http.StatusConflict, chunkstore.CodeNotChunkVolume, false
	case chunkRPCOutcomeUnknown(err):
		// A remote commit reply may be lost after publication. Preserve the
		// shared policy's admission evidence rather than claiming refusal.
		return http.StatusServiceUnavailable, chunkstore.CodeOutcomeUnknown, true
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusServiceUnavailable, chunkstore.CodeDeadlineExceeded, true
	// Every host cut slot held (host admission, --host-limit-dir): a wait
	// that ends when another cut releases its slot. Its own code, so a
	// caller can resend on exactly this refusal without reading messages.
	case errors.Is(err, hostlimit.ErrSlotsHeld):
		return http.StatusServiceUnavailable, codeHostSlotBusy, true
	case errors.Is(err, storage.ErrChunkCaptureRefused):
		return http.StatusServiceUnavailable, "capture_refused", true
	case errors.Is(err, layout.ErrPrecondition):
		// Last before default: a catalog transition (a snapshot delete) lost
		// its conditional HEAD write to another writer (a cleaning's begin);
		// nothing of it applied, and a retry reads HEAD again. Every other
		// cause an error also carries (terminal, uncertain or retryable)
		// decides first.
		return http.StatusConflict, codeHeadConflict, true
	default:
		return http.StatusInternalServerError, codeInternal, false
	}
}

// Only remote RPC loss enters this projection; typed domain answers above
// keep precedence. Missing evidence is conservative, never proof of no send.
func chunkRPCOutcomeUnknown(err error) bool {
	code := status.Code(err)
	if code != codes.Unavailable && code != codes.DeadlineExceeded {
		return false
	}
	policy, lookupErr := answer.PolicyOf(answer.EnsureEvidence(answer.PossiblyAdmitted, err))
	return lookupErr == nil && policy.Code == chunkstore.CodeOutcomeUnknown
}

func catalogStatus(code string) int {
	switch code {
	case chunkstore.CodeInvalidName, chunkstore.CodeInvalidLabel, chunkstore.CodeInvalidClass, chunkstore.CodeInvalidPolicy:
		return http.StatusBadRequest
	case chunkstore.CodeSnapshotNotFound:
		return http.StatusNotFound
	case chunkstore.CodeDeadlineExceeded, chunkstore.CodeRemoteUnavailable, chunkstore.CodeRemoteFull, chunkstore.CodeStoreNotSynced, chunkstore.CodeStoreSyncUnknown, chunkstore.CodeOutcomeUnknown:
		return http.StatusServiceUnavailable
	default: // snapshot_exists, snapshot_deleting, target_exists, geometry_mismatch, fork_incomplete, not_chunk_volume
		return http.StatusConflict
	}
}

// chunkAdmit runs the transport checks every route shares: method, then
// client. Like every /chunk/* response, they answer in JSON (ruling of
// 2026-11-15); the rest of the listener keeps plain text.
func (s *StatusServer) chunkAdmit(w http.ResponseWriter, r *http.Request, method string) bool {
	if r.Method != method {
		w.Header().Set("Allow", method)
		writeChunkErr(w, http.StatusMethodNotAllowed, codeMethodNotAllowed, false, "%s requires %s", r.URL.Path, method)
		return false
	}
	if !s.externalAccessAllowed() && !isLoopbackRemote(r.RemoteAddr) {
		writeChunkErr(w, http.StatusForbidden, codeForbidden, false, "chunk control restricted to loopback")
		return false
	}
	return true
}

// chunkTarget resolves the control for volumeID, or answers
// volume_not_served / not_chunk_volume.
func (s *StatusServer) chunkTarget(w http.ResponseWriter, volumeID string) ChunkControl {
	// The view alone: the whole status waits for the store, and so for its disk.
	if p := s.view.Projection(); volumeID == "" || volumeID != p.VolumeID {
		writeChunkErr(w, http.StatusNotFound, codeVolumeNotServed, false, "volume %q not served by this host (serves %q)", volumeID, p.VolumeID)
		return nil
	}
	s.mu.Lock()
	ctl := s.chunkControl
	s.mu.Unlock()
	if ctl == nil {
		writeChunkErr(w, http.StatusConflict, chunkstore.CodeNotChunkVolume, false, "volume %q has no chunk layer here", volumeID)
		return nil
	}
	return ctl
}

// The two refusals of the named entry's gate.
const (
	codeNamedRequestUnchecked    = "named_request_unchecked"    // the request names no incarnation
	codeNamedIncarnationMismatch = "named_incarnation_mismatch" // it names another one
)

// namedIncarnation is the token a request to a named volume's entry names:
// the record's id and THE RECORD's EPOCH of this process's accepted claim or
// restart write. The epoch is persisted in the record; a claim increments it,
// a restart and a detach keep it. Text: "<id>,<epoch>".
type namedIncarnation struct {
	VolumeID layout.VolumeID
	Epoch    uint64
}

func (n namedIncarnation) String() string {
	return n.VolumeID.String() + "," + strconv.FormatUint(n.Epoch, 10)
}

func parseNamedIncarnation(s string) (namedIncarnation, error) {
	idText, epochText, ok := strings.Cut(s, ",")
	if !ok {
		return namedIncarnation{}, errors.New("want <id>,<epoch>")
	}
	id, err := layout.ParseVolumeID(idText)
	if err != nil {
		return namedIncarnation{}, err
	}
	epoch, err := strconv.ParseUint(epochText, 10, 64)
	if err != nil || epoch == 0 || strconv.FormatUint(epoch, 10) != epochText {
		return namedIncarnation{}, fmt.Errorf("epoch %q is not a positive number", epochText)
	}
	return namedIncarnation{VolumeID: id, Epoch: epoch}, nil
}

// chunkMutationTarget is chunkTarget for a request that CHANGES the volume
// (cut, snapshot, snapshot delete, the schedule's now, detach). The entry
// matches a request to its volume by NAME, so a stale request (aimed at an
// earlier holder of the volume, replayed later) would act on the volume this
// process holds now. A NAMED volume's mutation therefore NAMES THE
// INCARNATION IT IS AIMED AT: at = (id, the record's epoch of this process's
// claim or restart write), as its start line prints it. The command line is
// not the token (it names the version a claim opens, and can be run again).
// "at" is judged by its PRESENCE: absent is unchecked (409); present but
// null, empty or not "<id>,<epoch>" is refused (400); another incarnation is
// refused (409) naming the current one; every refusal has zero effects.
// Reads are not gated; an unnamed volume refuses any "at", even null or empty,
// as the unknown field it always was.
func (s *StatusServer) chunkMutationTarget(ctx context.Context, w http.ResponseWriter, volumeID string, at json.RawMessage) ChunkControl {
	ctl := s.chunkTarget(w, volumeID)
	if ctl == nil {
		return nil
	}
	current, known, named := namedIncarnation{}, false, false
	if inc, ok := ctl.(interface {
		incarnation(context.Context, string) (namedIncarnation, bool, bool)
	}); ok {
		current, known, named = inc.incarnation(ctx, volumeID)
	}
	present := at != nil
	if !named {
		if present {
			writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, `decode request: json: unknown field "at"`)
			return nil
		}
		return ctl
	}
	if !present {
		writeChunkErr(w, http.StatusConflict, codeNamedRequestUnchecked, false, "volume %q is a named volume: a request that changes it names the incarnation it is aimed at (at: the id and record epoch its start line prints); nothing was done", volumeID)
		return nil
	}
	var text *string
	if err := json.Unmarshal(at, &text); err != nil || text == nil || *text == "" {
		writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "decode request: at: present but not a non-empty \"<id>,<epoch>\" string; nothing was done")
		return nil
	}
	want, err := parseNamedIncarnation(*text)
	if err != nil {
		writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "decode request: at: %v", err)
		return nil
	}
	if !known {
		writeChunkErr(w, http.StatusConflict, codeNamedRequestUnchecked, false, "volume %q is a named volume and this process cannot name its incarnation; nothing was done", volumeID)
		return nil
	}
	if want != current {
		writeChunkErr(w, http.StatusConflict, codeNamedIncarnationMismatch, false, "the request is aimed at %s; this process serves volume %q in the incarnation %s; nothing was done", want, volumeID, current)
		return nil
	}
	return ctl
}

func decodeChunkBody(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, chunkBodyLimit))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "decode %s request: %v", r.URL.Path, err)
		return false
	}
	// Exactly one JSON value: trailing data refuses the whole request.
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "decode %s request: trailing data after the JSON object", r.URL.Path)
		return false
	}
	return true
}

// chunkContext bounds a long operation by min(timeoutMs, OpDeadline).
func chunkContext(r *http.Request, timeoutMs int64) (context.Context, context.CancelFunc) {
	d := chunkstore.DefaultOpDeadline
	if timeoutMs > 0 && timeoutMs < d.Milliseconds() { // compare before converting: no overflow
		d = time.Duration(timeoutMs) * time.Millisecond
	}
	return context.WithTimeout(r.Context(), d)
}

func (s *StatusServer) handleChunkCut(w http.ResponseWriter, r *http.Request) {
	w = cutAPIResponseWriter{w}
	if r.Method == http.MethodGet {
		s.handleManualCutStatus(w, r)
		return
	}
	if !s.chunkAdmit(w, r, http.MethodPost) {
		return
	}
	var req struct {
		VolumeID   string `json:"volumeID"`
		MinLSN     uint64 `json:"minLSN"`
		TimeoutMs  int64  `json:"timeoutMs"`
		DeadlineNs *int64 `json:"deadlineNs"`

		// At: a named volume's request names the incarnation it is aimed at:
		// the record's id and epoch, as its process's start line prints them.
		At json.RawMessage `json:"at,omitempty"`
	}
	if !decodeChunkBody(w, r, &req) {
		return
	}
	ctl := s.chunkMutationTarget(r.Context(), w, req.VolumeID, req.At)
	if ctl == nil {
		return
	}
	window := chunkstore.DefaultOpDeadline
	if req.TimeoutMs > 0 {
		if req.TimeoutMs > int64(((1<<63-1)-int64(manualCutObservationSlack))/int64(time.Millisecond)) {
			writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "cut window is too large")
			return
		}
		window = time.Duration(req.TimeoutMs) * time.Millisecond
	}
	if req.TimeoutMs < 0 {
		writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "cut window must be positive")
		return
	}
	executor, ok := ctl.(manualCutExecutor)
	if !ok {
		writeChunkErr(w, http.StatusConflict, chunkstore.CodeNotChunkVolume, false, "volume control does not support manual cut handles")
		return
	}
	var deadline time.Time
	if req.DeadlineNs != nil {
		deadline = time.Unix(0, *req.DeadlineNs)
		if !time.Now().Before(deadline) {
			writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "cut deadline has expired")
			return
		}
	}
	h, err := executor.startManualCut(r.Context(), req.VolumeID, req.MinLSN, window, deadline)
	if err != nil {
		writeChunkFailure(w, err)
		return
	}
	timer := time.NewTimer(window)
	defer timer.Stop()
	select {
	case <-h.done:
	case <-storage.CutProgressSignal(h.ctx):
	case <-timer.C:
	case <-r.Context().Done():
		return
	}
	executor.writeManualCut(w, h)
}

func (s *StatusServer) handleChunkSnapshot(w http.ResponseWriter, r *http.Request) {
	if !s.chunkAdmit(w, r, http.MethodPost) {
		return
	}
	var req struct {
		VolumeID    string            `json:"volumeID"`
		Name        string            `json:"name"`
		RequestID   string            `json:"requestID"`
		Labels      map[string]string `json:"labels"`
		Consistency string            `json:"consistency"`
		ExpiresAtNs int64             `json:"expiresAtNs"`
		Class       string            `json:"class"`
		TimeoutMs   int64             `json:"timeoutMs"`

		// At: a named volume's request names the incarnation it is aimed at:
		// the record's id and epoch, as its process's start line prints them.
		At json.RawMessage `json:"at,omitempty"`
	}
	if !decodeChunkBody(w, r, &req) {
		return
	}
	if err := chunkstore.ValidateNewSnapshotName(req.Name); err != nil {
		writeChunkFailure(w, err)
		return
	}
	ctl := s.chunkMutationTarget(r.Context(), w, req.VolumeID, req.At)
	if ctl == nil {
		return
	}
	// A snapshot is an operation: the client asks for it with Prefer:
	// respond-async and reads its handle. The synchronous snapshot answer
	// and its in-flight replay are gone.
	if !strings.EqualFold(strings.TrimSpace(r.Header.Get("Prefer")), "respond-async") {
		writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "a snapshot is an operation: send Prefer: respond-async and read its handle")
		return
	}
	async, ok := ctl.(snapshotOperationExecutor)
	if !ok {
		writeChunkErr(w, http.StatusConflict, "snapshot_operations_unsupported", false, "snapshot operations unsupported")
		return
	}
	ctx, cancel := chunkContext(r, req.TimeoutMs)
	defer cancel()
	op, err := async.startSnapshotOperation(ctx, req.VolumeID, ChunkSnapshotRequest{Name: req.Name, RequestID: req.RequestID, Labels: req.Labels, Consistency: req.Consistency, ExpiresAtNs: req.ExpiresAtNs, Class: req.Class})
	if err != nil {
		writeChunkFailure(w, err)
		return
	}
	w.Header().Set("Location", snapshotOperationLocation(req.VolumeID, op))
	writeChunkJSON(w, http.StatusAccepted, snapshotOperationAdmissionAnswer(req.VolumeID, op))
}

func (s *StatusServer) handleChunkSnapshots(w http.ResponseWriter, r *http.Request) {
	if !s.chunkAdmit(w, r, http.MethodGet) {
		return
	}
	q := r.URL.Query()
	opts := chunkstore.ListOptions{Prefix: q.Get("prefix"), StartAfter: q.Get("startAfter")}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "limit=%q: a non-negative integer", v)
			return
		}
		opts.Limit = n
	}
	if v := q.Get("includeDeleting"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "includeDeleting=%q: true or false", v)
			return
		}
		opts.IncludeDeleting = b
	}
	vol := q.Get("volume")
	ctl := s.chunkTarget(w, vol)
	if ctl == nil {
		return
	}
	list, next, err := ctl.ListSnapshots(r.Context(), vol, opts)
	if err != nil {
		writeChunkFailure(w, err)
		return
	}
	writeChunkJSON(w, http.StatusOK, chunkstore.NewSnapshotListBody(vol, list, next))
}

func (s *StatusServer) handleChunkSnapshotDelete(w http.ResponseWriter, r *http.Request) {
	if !s.chunkAdmit(w, r, http.MethodPost) {
		return
	}
	var req struct {
		VolumeID string `json:"volumeID"`
		Name     string `json:"name"`
		// Gen is the snapshot's generation (an object-named volume requires
		// it). Only an ABSENT field selects the delete by name; any present
		// value (0 and null included) takes the generation path.
		Gen json.RawMessage `json:"gen,omitempty"`

		// At: a named volume's request names the incarnation it is aimed at:
		// the record's id and epoch, as its process's start line prints them.
		At json.RawMessage `json:"at,omitempty"`
	}
	if !decodeChunkBody(w, r, &req) {
		return
	}
	ctl := s.chunkMutationTarget(r.Context(), w, req.VolumeID, req.At)
	if ctl == nil {
		return
	}
	var state string
	var err error
	if len(req.Gen) > 0 {
		var gen uint64
		if string(req.Gen) != "null" {
			if uerr := json.Unmarshal(req.Gen, &gen); uerr != nil {
				writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "decode %s request: gen: %v", r.URL.Path, uerr)
				return
			}
		}
		state, err = ctl.DeleteSnapshotAt(r.Context(), req.VolumeID, req.Name, gen)
		if errors.Is(err, errSnapshotGenUnnamed) {
			writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "decode %s request: %v", r.URL.Path, err)
			return
		}
	} else {
		state, err = ctl.DeleteSnapshot(r.Context(), req.VolumeID, req.Name)
	}
	if err != nil {
		writeChunkFailure(w, err)
		return
	}
	writeChunkJSON(w, http.StatusOK, chunkstore.SnapshotDeleteBody{VolumeID: req.VolumeID, Name: req.Name, State: state})
}

// This is an explicit trigger of the configured schedule, not a new snapshot
// writer. The normal scheduler retains admission, retry and retention behavior.
func (s *StatusServer) handleChunkScheduleNow(w http.ResponseWriter, r *http.Request) {
	if !s.chunkAdmit(w, r, http.MethodPost) {
		return
	}
	var req struct {
		VolumeID string `json:"volumeID"`

		// At: a named volume's request names the incarnation it is aimed at:
		// the record's id and epoch, as its process's start line prints them.
		At json.RawMessage `json:"at,omitempty"`
	}
	if !decodeChunkBody(w, r, &req) {
		return
	}
	ctl := s.chunkMutationTarget(r.Context(), w, req.VolumeID, req.At)
	if ctl == nil {
		return
	}
	trigger, ok := ctl.(interface{ ScheduleSnapshotNow(string) bool })
	if !ok || !trigger.ScheduleSnapshotNow(req.VolumeID) {
		writeChunkErr(w, http.StatusConflict, "schedule_not_running", false, "volume %q has no running snapshot schedule", req.VolumeID)
		return
	}
	// 200 "queued": the request only queues an attempt of the existing
	// scheduler. Whether a snapshot results is known in the queued job, after
	// this answer (the worker picks the attempt's time after the dequeue, and
	// an attempt in the second of an existing scheduled snapshot is that
	// snapshot's retry and makes nothing): the body says it promises nothing.
	writeChunkJSON(w, http.StatusOK, map[string]string{"volumeID": req.VolumeID, "state": "queued", "message": scheduleNowMessage})
}

// scheduleNowMessage is what the schedule's "now" says besides "queued".
const scheduleNowMessage = "an attempt of the scheduled snapshot is queued; no snapshot is promised by this answer: read the snapshot list for the result"

func (s *StatusServer) handleChunkDetach(w http.ResponseWriter, r *http.Request) {
	if !s.chunkAdmit(w, r, http.MethodPost) {
		return
	}
	var req struct {
		VolumeID          string `json:"volumeID"`
		TimeoutMs         int64  `json:"timeoutMs"`
		Plain             bool   `json:"plain,omitempty"`
		Frozen            bool   `json:"frozen,omitempty"`
		FreezeStartedAtNs int64  `json:"freezeStartedAtNs,omitempty"`
		AllowOverBudget   bool   `json:"allowOverBudget,omitempty"`
		// A plain detach answers within timeoutMs, else in_progress with its
		// handle's id to poll at /chunk/cut?cutID= (CutTime r7).
		DeadlineNs *int64 `json:"deadlineNs,omitempty"`

		// At: a named volume's request names the incarnation it is aimed at:
		// the record's id and epoch, as its process's start line prints them.
		At json.RawMessage `json:"at,omitempty"`
	}
	if !decodeChunkBody(w, r, &req) {
		return
	}
	if (req.Frozen && (req.Plain || req.FreezeStartedAtNs <= 0 || time.Unix(0, req.FreezeStartedAtNs).After(time.Now()))) || (!req.Frozen && (req.FreezeStartedAtNs != 0 || req.AllowOverBudget)) {
		writeChunkErr(w, http.StatusBadRequest, codeInvalidFreezeBudget, false, "frozen requires a non-future freezeStartedAtNs and cannot combine with plain; allowOverBudget requires frozen")
		return
	}
	// M5 PlainStop -> Quiesce: the offline caller owns a finite wait.
	if req.Plain && req.TimeoutMs <= 0 {
		writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "plain detach requires positive timeoutMs")
		return
	}
	if req.Plain && req.TimeoutMs > int64(((1<<63-1)-int64(manualCutObservationSlack))/int64(time.Millisecond)) {
		writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "plain detach window is too large")
		return
	}
	if req.Plain {
		// A plain detach runs on a cut handle: its answers speak the
		// versioned cut API, as its polls on /chunk/cut do.
		w = cutAPIResponseWriter{w}
	}
	ctl := s.chunkMutationTarget(r.Context(), w, req.VolumeID, req.At)
	if ctl == nil {
		return
	}
	if executor, ok := ctl.(*chunkControl); ok && req.Plain {
		var deadline time.Time
		if req.DeadlineNs != nil {
			deadline = time.Unix(0, *req.DeadlineNs)
			if !time.Now().Before(deadline) {
				writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "detach deadline has expired")
				return
			}
		}
		window := time.Duration(req.TimeoutMs) * time.Millisecond
		h, err := executor.startPlainDetach(req.VolumeID, window, deadline)
		if err != nil {
			writeChunkFailure(w, err)
			return
		}
		timer := time.NewTimer(window)
		defer timer.Stop()
		select {
		case <-h.done:
		case <-timer.C:
		case <-r.Context().Done():
			return
		}
		executor.writeManualCut(w, h)
		return
	}
	if req.Plain {
		// The plain detach handle (startPlainDetach) replaced the one-request
		// plain detach; a control without handles cannot run it.
		writeChunkErr(w, http.StatusConflict, "plain_detach_unsupported", false, "plain detach unsupported")
		return
	}
	ctx, cancel := chunkContext(r, req.TimeoutMs)
	if c, ok := ctl.(*chunkControl); ok && c.onSealed != nil {
		// A named volume's detach runs to its own end when its client
		// leaves: a seal that lands must still end the process.
		cancel()
		ctx, cancel = chunkContext(r.WithContext(context.WithoutCancel(r.Context())), req.TimeoutMs)
	}
	defer cancel()
	var res ChunkDetachResponse
	var err error
	if req.Frozen {
		// Frozen detach is not supported in this release: refuse before any
		// provider call. The request fields stay so the strict decoder keeps
		// answering this typed refusal rather than an unknown-field 400.
		writeChunkErr(w, http.StatusConflict, "frozen_detach_unsupported", false, "frozen detach is not supported in this release; stop the guest and send a plain detach")
		return
	} else {
		res, err = ctl.Detach(ctx, req.VolumeID)
	}
	if err != nil {
		writeChunkFailure(w, err)
		return
	}
	writeChunkJSON(w, http.StatusOK, res)
	if c, ok := ctl.(*chunkControl); ok {
		c.tellSealed(res) // on the confirmed seal; the answer is written first when a client is still there
	}
}

// ---- the control over a durable provider and a catalog ----

// ChunkProvider is the durable provider's chunk surface the control uses.
type ChunkProvider interface {
	// CutVolume takes one quiesced cut and returns what it installed; with
	// minLSN > 0 it refuses an LSN never written before publishing, and
	// fails unless the cut reaches minLSN.
	CutVolume(ctx context.Context, volumeID string, minLSN uint64) (storage.ChunkCutResult, error)
	// DetachVolume stops the volume's I/O and periodic cuts and publishes
	// the detached final cut; it also returns the last written LSN.
	DetachVolume(ctx context.Context, volumeID string) (storage.ChunkCutResult, uint64, error)
	// KickMaintenance asks the volume's maintenance loop for one pass now
	// (its cleaning), as after a snapshot delete; false when no loop runs.
	KickMaintenance(volumeID string) bool
}

var errFrozenDetachUnsupported = errors.New("frozen detach unsupported by provider")

type chunkControl struct {
	// onSealed: a named volume's process only: called once, after the answer
	// to a detach that sealed the record by this holder's own write.
	onSealed   func(sealed string)
	sealedOnce sync.Once

	p                        ChunkProvider
	cat                      *chunkstore.BCatalog
	volume                   chunkstore.VolumeRef
	opMu                     sync.Mutex
	opQueue                  chan snapshotOperationJob
	opStarted                bool
	opLoopDone               bool
	opAdmissions             int
	opCtx                    context.Context
	opCancel                 context.CancelFunc
	opJobs                   map[string]struct{}
	cuts                     map[string]*manualCutHandle
	syncNext, syncNow        syncCalls // what waits for the next shared save, and what the one that runs answers
	syncRuns                 bool      // the goroutine that makes them lives
	testLeaveQueue           func()    // tests only: before the ticket of these saves is given back
	opClosed, opJoinedClosed bool
	opJoined                 chan struct{}
}

// NewNamedChunkControl is NewChunkControl for a NAMED volume's process. The
// incarnation every mutation at its entry must name (chunkMutationTarget) is
// read from the provider's attached holder (the record's epoch), never from
// the process's command line.
func NewNamedChunkControl(p ChunkProvider, cat *chunkstore.BCatalog, volume chunkstore.VolumeRef, onSealed func(sealed string)) ChunkControl {
	c := NewChunkControl(p, cat, volume).(*chunkControl)
	c.onSealed = onSealed
	return c
}

// NewChunkControl binds catalog operations to the master's immutable volume identity.
func NewChunkControl(p ChunkProvider, cat *chunkstore.BCatalog, volume chunkstore.VolumeRef) ChunkControl {
	ctx, cancel := context.WithCancel(context.Background())
	return &chunkControl{p: p, cat: cat, volume: volume, opCtx: ctx, opCancel: cancel, opJobs: map[string]struct{}{}, opJoined: make(chan struct{}), opQueue: make(chan snapshotOperationJob, snapshotOperationQueueLimit)}
}

// incarnation is a named volume's current token: its record's id and the
// epoch of this process's accepted claim or restart write, read from the
// provider's attached holder (known false when it cannot name one), and
// whether the volume is named.
func (c *chunkControl) incarnation(ctx context.Context, volumeID string) (namedIncarnation, bool, bool) {
	if !c.volume.IsNamed() {
		return namedIncarnation{}, false, false
	}
	hp, ok := c.p.(interface {
		LayoutHolder(context.Context, string) (layout.HolderID, error)
	})
	if !ok || c.volume.ID.IsZero() {
		return namedIncarnation{}, false, true
	}
	holder, err := hp.LayoutHolder(ctx, volumeID)
	if err != nil || holder.Epoch == 0 {
		return namedIncarnation{}, false, true
	}
	return namedIncarnation{VolumeID: c.volume.ID, Epoch: holder.Epoch}, true, true
}

func (c *chunkControl) catalogVolume(name string) (chunkstore.VolumeRef, error) {
	if c.cat == nil || name != c.volume.Name || c.volume.ID.IsZero() {
		return chunkstore.VolumeRef{}, layout.ErrIdentity
	}
	return c.volume, nil
}

func (c *chunkControl) Cut(ctx context.Context, volumeID string, minLSN uint64) (ChunkCutResponse, error) {
	r, err := c.p.CutVolume(ctx, volumeID, minLSN)
	if err != nil {
		return ChunkCutResponse{}, err
	}
	return ChunkCutResponse{VolumeID: volumeID, CutLSN: r.H, HeadGen: r.Head.Gen, HeadEpoch: r.Head.Epoch, Holder: r.Head.Holder,
		Noop: r.Noop, FullHash: r.FullHash, CandidateTail: r.CandidateTail, Stats: cutStatsBody(r.Stats)}, nil
}

// Snapshot belongs to the data path: its commit names the snapshot in HEAD.
// The control never records a second catalog entry after an ordinary cut.
func (c *chunkControl) snapshotOperationAttempt(ctx context.Context, volumeID string, req ChunkSnapshotRequest, expected *chunkstore.SnapshotOperation) (chunkstore.SnapshotInfo, error) {
	if err := chunkstore.ValidateNewSnapshotName(req.Name); err != nil {
		return chunkstore.SnapshotInfo{}, err
	}
	if _, err := c.catalogVolume(volumeID); err != nil {
		return chunkstore.SnapshotInfo{}, err
	}
	if err := chunkstore.ValidateSnapshotClass(req.Class); err != nil {
		return chunkstore.SnapshotInfo{}, err
	}
	if len(req.Labels) > layout.MaxSnapshotLabels {
		return chunkstore.SnapshotInfo{}, &chunkstore.CatalogError{Code: chunkstore.CodeInvalidLabel, Message: fmt.Sprintf("snapshot has %d labels; at most %d", len(req.Labels), layout.MaxSnapshotLabels)}
	}
	p, ok := c.p.(interface {
		SnapshotVolume(context.Context, string, string, layout.SnapshotMeta) (layout.Head, error)
	})
	if !ok {
		return chunkstore.SnapshotInfo{}, errors.New("chunk snapshot data path is not configured")
	}
	var op chunkstore.SnapshotOperation
	var store *chunkstore.LayoutStore
	if req.RequestID != "" {
		var err error
		store, err = c.cat.Store(c.volume)
		if err != nil {
			return chunkstore.SnapshotInfo{}, err
		}
		fingerprint, err := snapshotOperationFingerprint(req)
		if err != nil {
			return chunkstore.SnapshotInfo{}, err
		}
		_, present, headErr := c.cat.ReadHead(ctx, c.volume)
		if headErr != nil {
			return chunkstore.SnapshotInfo{}, headErr
		}
		if !present {
			return chunkstore.SnapshotInfo{}, layout.ErrHeadAbsent
		}
		if expected == nil {
			op, _, err = store.CreateSnapshotOperation(ctx, req.RequestID, "create", req.Name, fingerprint)
		} else {
			// A queued job owns an issued handle, not permission to admit its ID
			// again after retirement. Missing receipt files remain retryable.
			op, err = store.ReadSnapshotOperationHandle(ctx, expected.ID, expected.Verb, expected.Instance, expected.Sequence)
		}
		if err != nil {
			return chunkstore.SnapshotInfo{}, err
		}
		if op.Name != req.Name || op.Fingerprint != fingerprint {
			return chunkstore.SnapshotInfo{}, chunkstore.ErrSnapshotOperationIntent
		}
		if expected != nil && (op.Sequence != expected.Sequence || op.Instance != expected.Instance || (op.State != "succeeded" && op.State != "refused" && (op.Owner != expected.Owner || op.Revision != expected.Revision))) {
			return chunkstore.SnapshotInfo{}, chunkstore.ErrSnapshotOperationOwner
		}
		if op.State != "succeeded" && op.State != "refused" {
			// Defence (c): resolve a previous publication before re-admitting work.
			h, found, readErr := c.cat.ReadHead(ctx, c.volume)
			if readErr != nil {
				return chunkstore.SnapshotInfo{}, readErr
			}
			if found {
				for name, sn := range h.Snapshots {
					if sn.Meta.Operation != nil && sn.Meta.Operation.Instance == op.Instance {
						op, err = store.SettleSnapshotOperationFromHead(ctx, h, name, op.Owner)
						if err != nil {
							return chunkstore.SnapshotInfo{}, err
						}
						break
					}
				}
			}
		}
		if op.State != "succeeded" && op.State != "refused" {
			h, found, readErr := c.cat.ReadHead(ctx, c.volume)
			if readErr != nil {
				return chunkstore.SnapshotInfo{}, readErr
			}
			if !found {
				return chunkstore.SnapshotInfo{}, layout.ErrHeadAbsent
			}
			if sn, named := h.Snapshots[req.Name]; named && (sn.Meta.Operation == nil || sn.Meta.Operation.Instance != op.Instance) {
				op, err = store.AdvanceSnapshotOperation(ctx, op, "refused", nil, "snapshot_exists", chunkstore.SnapshotOperationFailure{Status: http.StatusConflict, Message: "snapshot name already belongs to another operation"})
				if err != nil {
					return chunkstore.SnapshotInfo{}, err
				}
			} else if !named && len(h.Snapshots) >= layout.MaxSnapshots {
				// A HEAD already at the limit refuses a new name before any
				// provider work; a provider error after execution stays
				// resumable (stalled), never terminal.
				op, err = store.AdvanceSnapshotOperation(ctx, op, "refused", nil, "snapshot_limit", chunkstore.SnapshotOperationFailure{Status: http.StatusConflict, Message: fmt.Sprintf("at most %d snapshots per volume; delete a snapshot, or let retention prune", layout.MaxSnapshots)})
				if err != nil {
					return chunkstore.SnapshotInfo{}, err
				}
			}
		}
		if op.State == "succeeded" {
			var result chunkstore.SnapshotInfo
			if err := json.Unmarshal(op.Result, &result); err != nil {
				return result, err
			}
			result.Replayed = true
			return result, nil
		}
		if op.State == "refused" {
			return chunkstore.SnapshotInfo{}, &snapshotOperationRefusal{status: op.ErrorStatus, code: op.ErrorCode, message: op.ErrorMessage}
		}
		if op.State == "accepted" || op.State == "stalled" || op.State == "running" && expected != nil {
			op, err = store.AdvanceSnapshotOperation(ctx, op, "running", nil, "")
			if err != nil {
				return chunkstore.SnapshotInfo{}, err
			}
		}
	}
	meta := layout.SnapshotMeta{CreatedNs: time.Now().UnixNano(), Class: req.Class, ExpiresNs: req.ExpiresAtNs, Labels: maps.Clone(req.Labels)}
	if store != nil {
		meta.Operation = &layout.SnapshotOperationBinding{ID: op.ID, Instance: op.Instance, Owner: op.Owner, Sequence: op.Sequence, Fingerprint: op.Fingerprint}
	}
	h, err := p.SnapshotVolume(hostlimit.WithClass(ctx, hostlimit.Urgent), volumeID, req.Name, meta)
	if err != nil {
		if store != nil {
			// Request cancellation stops work, not the durable outcome record. This
			// joined, bounded cleanup writes only its own receipt, never HEAD.
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			// A provider failure is not proof that its HEAD publication did not
			// apply. Only the pre-execution checks above may record refusal.
			// First honor a terminal outcome another observer already settled.
			current, readErr := store.ReadSnapshotOperationHandle(cleanup, op.ID, op.Verb, op.Instance, op.Sequence)
			if readErr != nil {
				stop()
				return chunkstore.SnapshotInfo{}, errors.Join(err, readErr)
			}
			if result, terminalErr, terminal := snapshotOperationTerminalAnswer(current); terminal {
				stop()
				return result, terminalErr
			}
			if errors.Is(err, storage.ErrChunkLayerFenced) || errors.Is(err, durable.ErrChunkEpochStale) || errors.Is(err, durable.ErrChunkNotPrimary) {
				// Authority comes from the typed cause, independently of the wire
				// outcome_unknown precedence. A displaced worker may observe a
				// receipt, but cannot mutate it.
				stop()
				return chunkstore.SnapshotInfo{}, err
			}
			_, writeErr := store.AdvanceSnapshotOperation(cleanup, op, "stalled", nil, "")
			if errors.Is(writeErr, chunkstore.ErrSnapshotOperationOwner) || errors.Is(writeErr, chunkstore.ErrSnapshotOperationTerminal) {
				current, readErr := store.ReadSnapshotOperationHandle(cleanup, op.ID, op.Verb, op.Instance, op.Sequence)
				stop()
				if readErr != nil {
					return chunkstore.SnapshotInfo{}, errors.Join(err, readErr)
				}
				if result, terminalErr, terminal := snapshotOperationTerminalAnswer(current); terminal {
					return result, terminalErr
				}
				return chunkstore.SnapshotInfo{}, chunkstore.ErrSnapshotOperationOwner
			}
			stop()
			if writeErr != nil {
				return chunkstore.SnapshotInfo{}, errors.Join(err, writeErr)
			}
		}
		return chunkstore.SnapshotInfo{}, err
	}
	if store != nil {
		settled, err := store.SettleSnapshotOperationFromHead(ctx, h, req.Name, op.Owner)
		if err != nil {
			return chunkstore.SnapshotInfo{}, err
		}
		var result chunkstore.SnapshotInfo
		if err = json.Unmarshal(settled.Result, &result); err != nil {
			return result, err
		}
		return result, nil
	}
	return chunkstore.SnapshotInfoFromHead(volumeID, req.Name, h), nil
}
func (c *chunkControl) ListSnapshots(ctx context.Context, volumeID string, opts chunkstore.ListOptions) ([]chunkstore.SnapshotInfo, string, error) {
	v, err := c.catalogVolume(volumeID)
	if err != nil {
		return nil, "", err
	}
	h, found, err := c.cat.ReadHead(ctx, v)
	if err != nil {
		return nil, "", err
	}
	if !found {
		return nil, "", layout.ErrHeadAbsent
	}
	names := make([]string, 0, len(h.Snapshots))
	for name := range h.Snapshots {
		if strings.HasPrefix(name, opts.Prefix) && name > opts.StartAfter {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	next := ""
	if opts.Limit > 0 && len(names) > opts.Limit {
		names = names[:opts.Limit]
		next = names[len(names)-1]
	}
	out := make([]chunkstore.SnapshotInfo, 0, len(names))
	for _, name := range names {
		sn := h.Snapshots[name]
		// The cut as created: the position recorded with the name, and the
		// generation and epoch recorded with the snapshot, never the current
		// HEAD's (later commits move those). An operation records both. A
		// snapshot without one records its stamped generation and no epoch
		// (epoch 0 is reported, meaning unknown). The stamped generation is
		// the publishing one for a name a v1.1 writer published; a legacy
		// name lists 0 until the first v1.1 HEAD write stamps it, and from
		// then on that write's generation, not its original publication's.
		info := chunkstore.SnapshotInfo{VolumeID: volumeID, Name: name, Root: sn.Root.String(), Dependents: sn.Dependents,
			CutLSN: sn.Position, HeadGen: sn.Gen, State: chunkstore.SnapActive,
			CreatedNs: sn.Meta.CreatedNs, Class: sn.Meta.Class, ExpiresAtNs: sn.Meta.ExpiresNs, Labels: maps.Clone(sn.Meta.Labels), ManifestBytes: sn.ManifestBytes}
		if b := sn.Meta.Operation; b != nil {
			info.OperationID = b.ID
			info.HeadGen, info.HeadEpoch = b.Generation, b.Epoch
		}
		out = append(out, info)
	}
	return out, next, nil
}

// DeleteSnapshot deletes volumeID's snapshot name, routed on the HEAD's
// version as the CLI routes it (chunkstore.SnapshotDeleteByNameIsV10):
// v1.0's name-only delete on a version-0 HEAD, at any format level; an
// operation delete of the incarnation the name holds now on a version-1
// HEAD, under an id made for this request (a new request is a new intent;
// the operation keeps its incarnation across its own resumes). Its HEAD
// writes run at the holder's assigned format level.
func (c *chunkControl) DeleteSnapshot(ctx context.Context, volumeID, name string) (string, error) {
	v, err := c.catalogVolume(volumeID)
	if err != nil {
		return "", err
	}
	if v.IsNamed() {
		// A named volume's snapshot is deleted by name AND generation
		// (DeleteSnapshotAt): a name alone could reach a later snapshot.
		return "", chunkstore.ErrSnapshotNeedsGen
	}
	st, err := c.cat.Store(v)
	if err != nil {
		return "", err
	}
	h, found, err := st.ReadHead(ctx)
	if err != nil {
		return "", err
	}
	level := c.formatLevel()
	ctx = layout.WithFormatLevel(ctx, level)
	if chunkstore.SnapshotDeleteByNameIsV10(h, found) {
		_, err = c.cat.DeleteSnapshot(ctx, v, name)
	} else {
		err = c.deleteSnapshotOperation(ctx, volumeID, v, st, name)
	}
	if err != nil {
		return "", err
	}
	// The deleted snapshot's chunks are removed by the holder's next
	// cleaning: ask for it now rather than at the next interval.
	c.p.KickMaintenance(volumeID)
	return "deleted", nil
}

// DeleteSnapshotAt deletes the snapshot name recorded at generation gen. On
// an object-named volume it is the one conditional record write, sent ONLY
// through the binding this process holds (chunkstore.HolderStore): before
// the opening bound the record and after the unbind it is refused
// (chunkstore.ErrNotHolder) and nothing is sent. The next cleaning removes
// the snapshot's objects. On another volume the generation is not used:
// DeleteSnapshot.
func (c *chunkControl) DeleteSnapshotAt(ctx context.Context, volumeID, name string, gen uint64) (string, error) {
	v, err := c.catalogVolume(volumeID)
	if err != nil {
		return "", err
	}
	if !v.IsNamed() {
		// An unnamed volume's request is as it always was: no "gen" field.
		return "", errSnapshotGenUnnamed
	}
	if gen == 0 {
		return "", chunkstore.ErrSnapshotNeedsGen
	}
	st, err := c.cat.HolderStore(v)
	if err != nil {
		return "", err
	}
	if _, err := layout.RunDeleteNamedSnapshotAt(layout.WithFormatLevel(ctx, c.formatLevel()), st, name, gen); err != nil {
		return "", err
	}
	c.p.KickMaintenance(volumeID)
	return "deleted", nil
}

// errSnapshotGenUnnamed: a "gen" field on an unnamed volume's snapshot delete,
// refused exactly as the strict decoder refused the unknown field before.
var errSnapshotGenUnnamed = errors.New(`json: unknown field "gen"`)

// deleteSnapshotOperation admits one delete operation for name and runs it.
// A run that finds the previous delete's intent not yet consumed (busy) or
// HEAD moved leaves the operation resumable: the holder kicks its cleaning,
// again only while an intent waits for it, and resumes the same operation,
// within holderDeleteResume, so its own request never leaves it stalled.
func (c *chunkControl) deleteSnapshotOperation(ctx context.Context, volumeID string, v chunkstore.VolumeRef, st *chunkstore.LayoutStore, name string) error {
	id, err := newHolderDeleteID()
	if err != nil {
		return err
	}
	op, err := st.AdmitSnapshotDeleteOperation(ctx, id, name, chunkstore.SnapshotDeleteTarget(st, name, 0))
	if err != nil {
		return err
	}
	end := time.Now().Add(holderDeleteResume)
	for try := 0; ; try++ {
		if op.State == "refused" {
			return &chunkstore.CatalogError{Code: op.ErrorCode, Message: op.ErrorMessage}
		}
		answer, runErr := c.cat.RunSnapshotDeleteOperation(ctx, v, op, nil)
		switch {
		case runErr == nil && answer.State == "succeeded":
			return nil
		case runErr == nil && answer.State == "refused":
			return &chunkstore.CatalogError{Code: answer.ErrorCode, Message: answer.ErrorMessage}
		case runErr != nil && !errors.Is(runErr, layout.ErrBusy) && !errors.Is(runErr, layout.ErrPrecondition):
			return runErr
		case time.Now().After(end):
			if runErr == nil {
				runErr = &chunkstore.CatalogError{Code: "no_progress", Message: "snapshot delete operation has not settled", Retryable: true}
			}
			return runErr
		}
		// A pass moves HEAD itself, so one for every try would refuse them all.
		kick := try == 0
		if !kick {
			h, _, err := st.ReadHead(ctx)
			kick = err == nil && h.List != nil
		}
		if kick {
			c.p.KickMaintenance(volumeID)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
		if op, err = st.ReadSnapshotOperationHandle(ctx, op.ID, op.Verb, op.Instance, op.Sequence); err != nil {
			return err
		}
	}
}

// formatLevel is the holder's assigned cluster format level, from a
// provider that reports it; 0 (fail closed) from one that does not.
func (c *chunkControl) formatLevel() uint8 {
	if l, ok := c.p.(interface{ FormatLevel() uint8 }); ok {
		return l.FormatLevel()
	}
	return 0
}

// newHolderDeleteID is a fresh operation id for one holder delete request
// (a test replaces it).
var newHolderDeleteID = func() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "holder-" + hex.EncodeToString(b[:]), nil
}

// holderDeleteResume bounds how long the holder resumes one delete
// operation that found the previous intent unconsumed or HEAD moved.
const holderDeleteResume = 30 * time.Second

func (c *chunkControl) ScheduleSnapshotNow(volumeID string) bool {
	if _, err := c.catalogVolume(volumeID); err != nil {
		return false
	}
	trigger, ok := c.p.(interface{ ScheduleSnapshotNow(string) bool })
	return ok && trigger.ScheduleSnapshotNow(volumeID)
}

func (c *chunkControl) Usage(ctx context.Context, volumeID string) (chunkstore.Usage, error) {
	v, err := c.catalogVolume(volumeID)
	if err != nil {
		return chunkstore.Usage{}, err
	}
	return c.cat.Usage(ctx, v)
}

// handleStatusChunk answers GET /status/chunk?volume=<id> from HEAD and
// its current root (no chunk data reads).
func (s *StatusServer) handleStatusChunk(w http.ResponseWriter, r *http.Request) {
	if !s.chunkAdmit(w, r, http.MethodGet) {
		return
	}
	volumeID := r.URL.Query().Get("volume")
	ctl := s.chunkTarget(w, volumeID)
	if ctl == nil {
		return
	}
	ctx, cancel := chunkContext(r, 0)
	defer cancel()
	u, err := ctl.Usage(ctx, volumeID)
	if err != nil {
		writeChunkFailure(w, err)
		return
	}
	writeChunkJSON(w, http.StatusOK, u)
}

func (c *chunkControl) Detach(ctx context.Context, volumeID string) (ChunkDetachResponse, error) {
	holder, named := c.namedHolder(ctx, volumeID)
	r, last, err := c.p.DetachVolume(ctx, volumeID)
	resp, respErr := chunkDetachResponse(volumeID, r, last, err)
	return c.sealed(holder, named, r, resp, respErr)
}

// namedHolder is the holder a named volume's detach is sent as, read BEFORE
// the detach (the provider may drop the attachment once it seals).
func (c *chunkControl) namedHolder(ctx context.Context, volumeID string) (layout.HolderID, bool) {
	if !c.volume.IsNamed() {
		return layout.HolderID{}, false
	}
	hp, ok := c.p.(interface {
		LayoutHolder(context.Context, string) (layout.HolderID, error)
	})
	if !ok {
		return layout.HolderID{}, false
	}
	holder, err := hp.LayoutHolder(ctx, volumeID)
	if err != nil || holder.Epoch == 0 || holder.Holder == "" {
		return layout.HolderID{}, false
	}
	return holder, true
}

// sealed adds the seal to a named volume's detach answer: only when the
// detach succeeded and its result is the record Detached BY THIS HOLDER at
// THIS EPOCH (its own final write; another writer's Detached, or a refused
// or unsettled write, is no seal).
func (c *chunkControl) sealed(holder layout.HolderID, named bool, r storage.ChunkCutResult, resp ChunkDetachResponse, respErr error) (ChunkDetachResponse, error) {
	if respErr != nil || !named || c.volume.ID.IsZero() {
		return resp, respErr
	}
	by := r.Head.DetachedBy
	if r.Head.State != storage.ChunkHeadDetached || by == nil || by.Holder != holder.Holder || by.Epoch != holder.Epoch || r.Head.Gen == 0 {
		return resp, respErr
	}
	resp.Sealed = c.volume.ID.String() + "," + strconv.FormatUint(r.Head.Gen, 10)
	return resp, nil
}

// tellSealed tells a named volume's process, once and only after the answer
// was written, that its record is sealed: it closes its guests and exits 0.
func (c *chunkControl) tellSealed(resp ChunkDetachResponse) {
	if resp.Sealed == "" || c.onSealed == nil {
		return
	}
	c.sealedOnce.Do(func() { c.onSealed(resp.Sealed) })
}

func (c *chunkControl) DetachFrozen(ctx context.Context, volumeID string, opts storage.FrozenDetachOptions) (ChunkDetachResponse, error) {
	p, ok := c.p.(interface {
		DetachVolumeFrozen(context.Context, string, storage.FrozenDetachOptions) (storage.ChunkCutResult, uint64, error)
	})
	if !ok {
		return ChunkDetachResponse{}, errFrozenDetachUnsupported
	}
	holder, named := c.namedHolder(ctx, volumeID)
	r, last, err := p.DetachVolumeFrozen(ctx, volumeID, opts)
	resp, respErr := chunkDetachResponse(volumeID, r, last, err)
	return c.sealed(holder, named, r, resp, respErr)
}

func (c *chunkControl) DetachPlain(ctx context.Context, volumeID string) (ChunkDetachResponse, error) {
	p, ok := c.p.(interface {
		DetachVolumePlain(context.Context, string) (storage.ChunkCutResult, uint64, error)
	})
	if !ok {
		return ChunkDetachResponse{}, fmt.Errorf("plain detach unsupported by provider")
	}
	holder, named := c.namedHolder(ctx, volumeID)
	r, last, err := p.DetachVolumePlain(ctx, volumeID)
	resp, respErr := chunkDetachResponse(volumeID, r, last, err)
	return c.sealed(holder, named, r, resp, respErr)
}

func chunkDetachResponse(volumeID string, r storage.ChunkCutResult, last uint64, err error) (ChunkDetachResponse, error) {
	if err != nil {
		return ChunkDetachResponse{}, err
	}
	response := ChunkDetachResponse{VolumeID: volumeID, CutLSN: r.H, HeadGen: r.Head.Gen, HeadEpoch: r.Head.Epoch, LastWrittenLSN: last}
	if r.Precopy.Frozen {
		response.Precopy = &r.Precopy
	}
	return response, nil
}

type snapshotOperationRefusal struct {
	status        int
	code, message string
	cause         error
}

func (e *snapshotOperationRefusal) Error() string { return e.message }
func (e *snapshotOperationRefusal) Unwrap() error { return e.cause }

func snapshotOperationFingerprint(req ChunkSnapshotRequest) (string, error) {
	req.RequestID = ""
	if len(req.Labels) == 0 {
		req.Labels = nil
	}
	if req.Consistency == "" {
		req.Consistency = "crash"
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	fingerprint := sha256.Sum256(raw)
	return hex.EncodeToString(fingerprint[:]), nil
}
