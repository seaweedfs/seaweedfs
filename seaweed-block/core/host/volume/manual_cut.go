package volume

import (
	"context"
	"crypto/rand"
	"net/http"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

const manualCutHandleLimit = 4
const manualCutObservationSlack = 5 * time.Second

type manualCutHandle struct {
	id, volume string
	// kind is "" for a manual cut, handleKindDetach for an observed plain
	// detach (one store, one status route; plain_detach_handle.go).
	kind      string
	ctx       context.Context
	done      chan struct{}
	ended     time.Time
	retention time.Duration
	result    ChunkCutResponse
	detach    ChunkDetachResponse
	err       error
}
type manualCutExecutor interface {
	startManualCut(context.Context, string, uint64, time.Duration, time.Time) (*manualCutHandle, error)
	writeManualCut(http.ResponseWriter, *manualCutHandle)
}

type manualCutProvider interface {
	AdmitManualCut(context.Context, string, uint64, string) (func(context.Context) (storage.ChunkCutResult, error), error)
}

func (c *chunkControl) retireManualCutsLocked(now time.Time) {
	for id, h := range c.cuts {
		if !h.ended.IsZero() && !now.Before(h.ended.Add(h.retention)) {
			delete(c.cuts, id)
		}
	}
}

// Reservation, admission and work are registered before leaving the control
// lock, so Close cannot finish while an admitted worker still owns capture.
// HTTP cancellation stops observation only; work belongs to opCtx.
func (c *chunkControl) startManualCut(admission context.Context, volume string, minLSN uint64, window time.Duration, deadline time.Time) (*manualCutHandle, error) {
	provider, ok := c.p.(manualCutProvider)
	if !ok {
		return nil, &manualCutUnsupported{}
	}
	c.opMu.Lock()
	if c.opClosed {
		c.opMu.Unlock()
		return nil, storage.ErrChunkLayerClosed
	}
	c.retireManualCutsLocked(time.Now())
	if c.handlesOfKindLocked("") >= manualCutHandleLimit {
		c.opMu.Unlock()
		return nil, &storage.CutBusyError{Reason: "handles_full"}
	}
	// Detach priority (CutTime r8d): while a stop's handle is live, a new
	// manual cut is refused, retryably, naming the stop; the stop takes the
	// capture lock next, and no stream of manual cuts can postpone it.
	for _, d := range c.cuts {
		if d.kind == handleKindDetach && d.ended.IsZero() {
			c.opMu.Unlock()
			return nil, &storage.CutBusyError{CutID: d.id, Reason: "detach_in_progress"}
		}
	}
	if c.cuts == nil {
		c.cuts = make(map[string]*manualCutHandle)
	}
	h := &manualCutHandle{id: rand.Text(), volume: volume, done: make(chan struct{}), retention: window + manualCutObservationSlack}
	c.cuts[h.id] = h
	c.opAdmissions++
	c.opMu.Unlock()
	// Admission is immediate, but shutdown still cancels its context if a
	// provider validation step is interrupted.
	admit, cancelAdmission := context.WithCancel(admission)
	stopRoot := context.AfterFunc(c.opCtx, cancelAdmission)
	work, err := provider.AdmitManualCut(admit, volume, minLSN, h.id)
	stopRoot()
	cancelAdmission()
	if err != nil {
		c.opMu.Lock()
		delete(c.cuts, h.id)
		c.opAdmissions--
		c.maybeJoinSnapshotOperationsLocked()
		c.opMu.Unlock()
		return nil, err
	}
	root := c.opCtx
	stopDeadline := func() {}
	if !deadline.IsZero() {
		root, stopDeadline = context.WithDeadline(root, deadline)
	}
	ctx, stopWindow := storage.WithCutProgressWindow(root, window)
	c.opMu.Lock()
	h.ctx = ctx
	c.opMu.Unlock()
	go func() {
		r, err := work(ctx)
		err = storage.CutWindowError(ctx, err)
		stopWindow()
		stopDeadline()
		c.opMu.Lock()
		h.result = ChunkCutResponse{CutID: h.id, VolumeID: volume, CutLSN: r.H, HeadGen: r.Head.Gen, HeadEpoch: r.Head.Epoch, Holder: r.Head.Holder, Noop: r.Noop, FullHash: r.FullHash, CandidateTail: r.CandidateTail, Stats: cutStatsBody(r.Stats)}
		h.err = err
		h.ended = time.Now()
		close(h.done)
		c.opAdmissions--
		c.maybeJoinSnapshotOperationsLocked()
		c.opMu.Unlock()
	}()
	return h, nil
}

type manualCutUnsupported struct{}

func (*manualCutUnsupported) Error() string {
	return "manual cut admission is unsupported by this provider"
}

func (c *chunkControl) writeManualCut(w http.ResponseWriter, h *manualCutHandle) {
	c.opMu.Lock()
	result, detach, err, ended, ctx := h.result, h.detach, h.err, h.ended, h.ctx
	c.opMu.Unlock()
	if ended.IsZero() {
		writeChunkJSON(w, http.StatusAccepted, struct {
			Code     string `json:"code"`
			ID       string `json:"cutID"`
			Sequence uint64 `json:"sequence"`
		}{"in_progress", h.id, storage.CutProgressSequence(ctx)})
		return
	}
	if err != nil {
		status, code, retry := chunkErrorCode(err)
		writeChunkJSON(w, status, chunkErrorBody{CutID: h.id, Code: code, Message: err.Error(), Retryable: retry})
		return
	}
	if h.kind == handleKindDetach {
		writeChunkJSON(w, http.StatusOK, struct {
			ChunkDetachResponse
			CutID string `json:"cutID"`
		}{detach, h.id})
		return
	}
	writeChunkJSON(w, http.StatusOK, result)
}
func (s *StatusServer) handleManualCutStatus(w http.ResponseWriter, r *http.Request) {
	if !s.chunkAdmit(w, r, http.MethodGet) {
		return
	}
	ctl := s.chunkTarget(w, r.URL.Query().Get("volumeID"))
	if ctl == nil {
		return
	}
	c, ok := ctl.(*chunkControl)
	id := r.URL.Query().Get("cutID")
	if !ok || id == "" {
		writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "cut status requires a cutID")
		return
	}
	c.opMu.Lock()
	c.retireManualCutsLocked(time.Now())
	h := c.cuts[id]
	c.opMu.Unlock()
	if h == nil {
		writeChunkJSON(w, http.StatusNotFound, chunkErrorBody{CutID: id, Code: "unknown_cut_id", Message: "cut handle is unknown in this process"})
		return
	}
	c.writeManualCut(w, h)
}
