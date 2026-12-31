package volume

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/hostlimit"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// handleKindSync marks the save of a sync to the store while it runs, so that a
// stop finds it as it finds a manual cut. Nothing is kept of it after its end.
const handleKindSync = "sync"

const (
	syncPoll     = 10 * time.Millisecond  // for the volume's own capture
	syncSlotPoll = 250 * time.Millisecond // for a slot of the server
)

type syncProvider interface {
	manualCutProvider
	// CutTicket is a place in the server's queue for a slot; nil where there is none.
	CutTicket(dueHostNs int64) (*hostlimit.Ticket, error)
}

// syncAnswer is the end of a save, for one of the calls that share it.
type syncAnswer struct {
	result ChunkCutResponse
	err    error
}

// syncCalls are calls that one save answers.
type syncCalls map[chan syncAnswer]struct{}

// syncToStore answers when everything that was written before the call is in the
// object store. A save that already runs fixed its content before the call, so
// the call joins those that wait for the next one. One goroutine makes the saves,
// one after the other, while a call waits. ctx is the caller's; a save that has
// begun goes on without it.
func (c *chunkControl) syncToStore(ctx context.Context, volume string) (ChunkCutResponse, error) {
	provider, ok := c.p.(syncProvider)
	if !ok {
		return ChunkCutResponse{}, &manualCutUnsupported{}
	}
	me := make(chan syncAnswer, 1)
	c.opMu.Lock()
	if err := c.mayNotSyncLocked(); err != nil {
		c.opMu.Unlock()
		return ChunkCutResponse{}, err
	}
	if c.syncNext == nil {
		c.syncNext = syncCalls{}
	}
	c.syncNext[me] = struct{}{}
	if !c.syncRuns {
		c.syncRuns = true
		c.opAdmissions++ // Close waits for it
		go c.runSyncs(provider, volume)
	}
	c.opMu.Unlock()
	select {
	case a := <-me:
		return a.result, a.err
	case <-ctx.Done():
		c.opMu.Lock()
		delete(c.syncNext, me)
		delete(c.syncNow, me)
		c.opMu.Unlock()
		return ChunkCutResponse{}, ctx.Err()
	}
}

// mayNotSyncLocked: a stop makes its own last save, and no call puts it off.
func (c *chunkControl) mayNotSyncLocked() error {
	if c.opClosed {
		return storage.ErrChunkLayerClosed
	}
	if d := c.runningDetachLocked(); d != nil {
		return &storage.CutBusyError{CutID: d.id, Reason: "detach_in_progress"}
	}
	return nil
}

// refuseSyncsLocked: a stop has begun, and the calls that wait hear it at once. A
// save that runs still answers its own.
func (c *chunkControl) refuseSyncsLocked() {
	for call := range c.syncNext {
		call <- syncAnswer{err: c.mayNotSyncLocked()}
	}
	clear(c.syncNext)
}

// runSyncs makes saves until no call waits.
func (c *chunkControl) runSyncs(provider syncProvider, volume string) {
	var place *hostlimit.Ticket // in the server's queue for a slot, as a save by the timer has it
	for {
		r, err := c.syncOnce(provider, volume, &place)
		// Other volumes save, or this save gave its slot to one of them.
		wait := errors.Is(err, hostlimit.ErrSlotsHeld) || errors.Is(err, storage.ErrCutYielded)
		a := syncAnswer{err: err, result: ChunkCutResponse{VolumeID: volume, CutLSN: r.H, HeadGen: r.Head.Gen, HeadEpoch: r.Head.Epoch, Holder: r.Head.Holder, Noop: r.Noop, FullHash: r.FullHash, Stats: cutStatsBody(r.Stats)}}
		c.opMu.Lock()
		if wait {
			maps.Copy(c.syncNext, c.syncNow) // the next save has all that this one would have had
		} else {
			for call := range c.syncNow {
				call <- a
			}
		}
		c.syncNow = nil
		c.opMu.Unlock()
		if wait {
			select {
			case <-time.After(syncSlotPoll):
			case <-c.opCtx.Done():
			}
		}
		c.opMu.Lock()
		for len(c.syncNext) == 0 { // after the pause, so that no turn begins for nobody
			if place == nil {
				c.syncRuns = false
				c.opAdmissions--
				c.maybeJoinSnapshotOperationsLocked()
				c.opMu.Unlock()
				return
			}
			c.opMu.Unlock() // the place is a file: no stop waits for its removal
			c.leaveQueue(place)
			place = nil
			c.opMu.Lock()
		}
		c.opMu.Unlock()
	}
}

func (c *chunkControl) leaveQueue(place *hostlimit.Ticket) {
	if c.testLeaveQueue != nil {
		c.testLeaveQueue()
	}
	place.Close()
}

// syncOnce waits for the volume's capture and makes one save with it. When it has
// the capture, and before the save fixes its content, it takes the calls that wait.
// It makes none when every caller has left.
func (c *chunkControl) syncOnce(provider syncProvider, volume string, place **hostlimit.Ticket) (storage.ChunkCutResult, error) {
	h := &manualCutHandle{id: rand.Text(), volume: volume, kind: handleKindSync, done: make(chan struct{})}
	var work func(context.Context) (storage.ChunkCutResult, error)
	var err error
	if *place == nil || (*place).Consumed() { // before the capture: a disk that hangs here holds no stop
		*place, err = provider.CutTicket(hostlimit.HostNow())
	}
	if err == nil {
		if work, err = c.syncTurn(provider, volume, h.id); work == nil && err == nil {
			return storage.ChunkCutResult{}, nil
		}
	}
	base := c.opCtx
	if *place != nil {
		base = hostlimit.WithTicket(base, *place)
	}
	ctx, stop := storage.WithCutProgressWindow(base, storage.DefaultCutProgressWindow)
	defer stop()
	c.opMu.Lock()
	c.syncNow, c.syncNext = c.syncNext, syncCalls{}
	if err == nil {
		err = c.mayNotSyncLocked() // a stop can have come while the capture was taken
	}
	if err != nil || len(c.syncNow) == 0 {
		c.opMu.Unlock()
		if work != nil {
			stop()
			_, _ = work(ctx) // gives the capture back
		}
		return storage.ChunkCutResult{}, err
	}
	h.ctx = ctx // a stop that comes now links its window to this one
	if c.cuts == nil {
		c.cuts = make(map[string]*manualCutHandle)
	}
	c.cuts[h.id] = h
	c.opMu.Unlock()
	r, err := work(ctx)
	err = storage.CutWindowError(ctx, err)
	c.opMu.Lock()
	h.ended = time.Now()
	delete(c.cuts, h.id)
	close(h.done)
	c.opMu.Unlock()
	return r, err
}

// syncTurn takes the volume's capture when it is free. A stop goes first. It has
// neither work nor an error when no call waits any more.
func (c *chunkControl) syncTurn(provider manualCutProvider, volume, id string) (func(context.Context) (storage.ChunkCutResult, error), error) {
	for {
		c.opMu.Lock()
		err, calls := c.mayNotSyncLocked(), len(c.syncNext)
		c.opMu.Unlock()
		if err != nil || calls == 0 {
			return nil, err
		}
		work, err := provider.AdmitManualCut(c.opCtx, volume, 0, id)
		var busy *storage.CutBusyError
		if !errors.As(err, &busy) {
			return work, err
		}
		select {
		case <-time.After(syncPoll):
		case <-c.opCtx.Done():
		}
	}
}

const (
	codeNotInStore = "not_in_store" // its cause is the code of the save that failed
	codeStopping   = "stopping"
)

// chunkSyncResponse is a yes: everything that was written before the call is in
// the object store, in this saved state.
type chunkSyncResponse struct {
	VolumeID string `json:"volumeID"`
	Right    string `json:"right"`
	CutLSN   uint64 `json:"cutLSN"`
	HeadGen  uint64 `json:"headGen"`
}

// syncExecutor is a control that shares saves.
type syncExecutor interface {
	syncToStore(ctx context.Context, volume string) (ChunkCutResponse, error)
}

// handleChunkSync answers after the save, however long it takes: no time limit
// makes a yes or a no. After every other answer than a yes the call can be sent again.
func (s *StatusServer) handleChunkSync(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	rights := s.volumeRights
	s.mu.Unlock()
	if rights == nil {
		writeChunkNoRoute(w, r)
		return
	}
	if !s.chunkAdmit(w, r, http.MethodPost) {
		return
	}
	var req struct {
		VolumeID  string          `json:"volumeID"`
		At        json.RawMessage `json:"at,omitempty"`
		Right     string          `json:"right"`
		TimeoutMs int64           `json:"timeoutMs,omitempty"` // as in an attach
	}
	if !decodeChunkBody(w, r, &req) {
		return
	}
	ctl := s.chunkMutationTarget(r.Context(), w, req.VolumeID, req.At)
	if ctl == nil {
		return
	}
	if req.Right == "" {
		writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "right is the current right; nothing was done")
		return
	}
	if now := rights.Right(); now.Right != req.Right {
		writeRightErr(w, &nvme.RightMismatchError{Right: now.Right, Label: now.Label})
		return
	}
	c, ok := ctl.(syncExecutor)
	if !ok {
		writeChunkErr(w, http.StatusConflict, chunkstore.CodeNotChunkVolume, false, "the volume is not saved in an object store")
		return
	}
	a, err := c.syncToStore(r.Context(), req.VolumeID)
	if err != nil {
		writeSyncErr(w, err)
		return
	}
	writeChunkJSON(w, http.StatusOK, chunkSyncResponse{VolumeID: req.VolumeID, Right: req.Right, CutLSN: a.CutLSN, HeadGen: a.HeadGen})
}

func writeSyncErr(w http.ResponseWriter, err error) {
	var busy *storage.CutBusyError
	_, cause, _ := chunkErrorCode(err)
	switch {
	case errors.As(err, &busy) || errors.Is(err, storage.ErrChunkLayerClosed):
		writeChunkErr(w, http.StatusConflict, codeStopping, true, "the volume is being stopped; the answer of the stop says what is saved")
	case cause == chunkstore.CodeOutcomeUnknown:
		writeChunkErr(w, http.StatusServiceUnavailable, cause, true, "%v; send the same call again", err)
	default:
		writeChunkJSON(w, http.StatusConflict, struct {
			chunkErrorBody
			Cause string `json:"cause"`
		}{chunkErrorBody{Code: codeNotInStore, Message: err.Error() + "; send the same call again", Retryable: true}, cause})
	}
}
