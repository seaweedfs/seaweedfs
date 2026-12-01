package volume

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"strconv"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

const snapshotOperationQueueLimit = 4096

func snapshotOperationTerminalAnswer(op chunkstore.SnapshotOperation) (chunkstore.SnapshotInfo, error, bool) {
	if op.State == "refused" {
		return chunkstore.SnapshotInfo{}, &snapshotOperationRefusal{status: op.ErrorStatus, code: op.ErrorCode, message: op.ErrorMessage}, true
	}
	if op.State != "succeeded" {
		return chunkstore.SnapshotInfo{}, nil, false
	}
	var result chunkstore.SnapshotInfo
	err := json.Unmarshal(op.Result, &result)
	return result, err, true
}

// Legacy synchronous observation of an in-flight ID never starts another cut.
// Changed intent still refuses deterministically; a settled result can replay
// before the original worker removes its process-local queue entry.
func (c *chunkControl) snapshotOperationInFlight(ctx context.Context, volume string, req ChunkSnapshotRequest) (chunkstore.SnapshotInfo, error) {
	if _, err := c.catalogVolume(volume); err != nil {
		return chunkstore.SnapshotInfo{}, err
	}
	st, err := c.cat.Store(c.volume)
	if err != nil {
		return chunkstore.SnapshotInfo{}, err
	}
	op, found, err := st.ReadSnapshotOperation(ctx, req.RequestID, "create")
	if err != nil {
		return chunkstore.SnapshotInfo{}, err
	}
	if !found {
		return chunkstore.SnapshotInfo{}, chunkstore.ErrSnapshotOperationOwner
	}
	fingerprint, err := snapshotOperationFingerprint(req)
	if err != nil {
		return chunkstore.SnapshotInfo{}, err
	}
	if op.Name != req.Name || op.Fingerprint != fingerprint {
		return chunkstore.SnapshotInfo{}, chunkstore.ErrSnapshotOperationIntent
	}
	if result, terminalErr, terminal := snapshotOperationTerminalAnswer(op); terminal {
		return result, terminalErr
	}
	return chunkstore.SnapshotInfo{}, chunkstore.ErrSnapshotOperationOwner
}

type snapshotOperationJob struct {
	volume    string
	request   ChunkSnapshotRequest
	operation chunkstore.SnapshotOperation
}

type snapshotOperationExecutor interface {
	startSnapshotOperation(context.Context, string, ChunkSnapshotRequest) (chunkstore.SnapshotOperation, error)
	readSnapshotOperation(context.Context, string, string, string, string, ...string) (chunkstore.SnapshotOperation, error)
	closeSnapshotOperations(context.Context) error
}

type snapshotOperationAnswer struct {
	Handle  string `json:"handle"`
	ID      string `json:"operation_id"`
	Target  string `json:"target"`
	Verb    string `json:"verb"`
	State   string `json:"state"`
	Result  any    `json:"result,omitempty"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
	Status  int    `json:"status,omitempty"`
}

func snapshotOperationPublicAnswer(volume string, op chunkstore.SnapshotOperation) snapshotOperationAnswer {
	var result any
	if len(op.Result) > 0 {
		result = op.Result
	}
	return snapshotOperationAnswer{Handle: snapshotOperationLocation(volume, op), ID: op.ID, Target: op.VolumeID.String(), Verb: op.Verb, State: op.State, Result: result, Code: op.ErrorCode, Message: op.ErrorMessage, Status: op.ErrorStatus}
}

func snapshotOperationLocation(volume string, op chunkstore.SnapshotOperation) string {
	q := url.Values{"volume": {volume}, "volume_id": {op.VolumeID.String()}, "request_id": {op.ID}, "verb": {op.Verb}, "instance": {op.Instance}, "sequence": {strconv.FormatUint(op.Sequence, 10)}}
	return "/chunk/operations?" + q.Encode()
}

// Admission persists intent before registering work. The request context only
// bounds admission; the actual attempt belongs to this control's process root.
func (c *chunkControl) startSnapshotOperation(ctx context.Context, volume string, req ChunkSnapshotRequest) (chunkstore.SnapshotOperation, error) {
	c.opMu.Lock()
	closed := c.opClosed
	c.opMu.Unlock()
	if closed {
		return chunkstore.SnapshotOperation{}, storage.ErrChunkLayerClosed
	}
	ctx, cancel := context.WithCancel(ctx)
	stopRoot := context.AfterFunc(c.opCtx, cancel)
	defer func() { stopRoot(); cancel() }()
	if _, err := c.catalogVolume(volume); err != nil {
		return chunkstore.SnapshotOperation{}, err
	}
	if req.RequestID == "" || len(req.RequestID) > 128 {
		return chunkstore.SnapshotOperation{}, &chunkstore.CatalogError{Code: chunkstore.CodeInvalidName, Message: "requestID must be 1..128 bytes for asynchronous snapshots"}
	}
	if err := layout.CheckSnapshot(req.Name, layout.SnapshotMeta{Class: req.Class, ExpiresNs: req.ExpiresAtNs, Labels: req.Labels}); err != nil {
		return chunkstore.SnapshotOperation{}, err
	}
	if err := chunkstore.ValidateSnapshotClass(req.Class); err != nil {
		return chunkstore.SnapshotOperation{}, err
	}
	h, found, err := c.cat.ReadHead(ctx, c.volume)
	if err != nil {
		return chunkstore.SnapshotOperation{}, err
	}
	if !found {
		return chunkstore.SnapshotOperation{}, layout.ErrHeadAbsent
	}
	fingerprint, err := snapshotOperationFingerprint(req)
	if err != nil {
		return chunkstore.SnapshotOperation{}, err
	}
	store, err := c.cat.Store(c.volume)
	if err != nil {
		return chunkstore.SnapshotOperation{}, err
	}
	op, exists, err := store.ReadSnapshotOperation(ctx, req.RequestID, "create")
	if err != nil && !errors.Is(err, chunkstore.ErrSnapshotOperationIncomplete) {
		return chunkstore.SnapshotOperation{}, err
	}
	if exists {
		if op.Name != req.Name || op.Fingerprint != fingerprint {
			return chunkstore.SnapshotOperation{}, chunkstore.ErrSnapshotOperationIntent
		}
		if op.State == "succeeded" || op.State == "refused" {
			return op, nil
		}
	}
	if h.State != layout.StateLive {
		return chunkstore.SnapshotOperation{}, layout.ErrDetached
	}
	// Reserve capacity before creating a new intent. Duplicate in-flight and
	// terminal replays do not consume another slot, even at capacity.
	c.opMu.Lock()
	if c.opClosed {
		c.opMu.Unlock()
		return chunkstore.SnapshotOperation{}, storage.ErrChunkLayerClosed
	}
	if _, queued := c.opJobs[req.RequestID]; queued {
		c.opMu.Unlock()
		if !exists {
			return chunkstore.SnapshotOperation{}, &chunkstore.CatalogError{Code: "operation_capacity", Message: "previous incarnation is finishing; retry the same request ID", Retryable: true}
		}
		return op, nil
	}
	if len(c.opJobs)+c.opAdmissions >= snapshotOperationQueueLimit {
		c.opMu.Unlock()
		return chunkstore.SnapshotOperation{}, &chunkstore.CatalogError{Code: "operation_capacity", Message: "snapshot operation queue is full; retry the same request ID", Retryable: true}
	}
	c.opAdmissions++
	c.opMu.Unlock()
	defer func() { c.opMu.Lock(); c.opAdmissions--; c.maybeJoinSnapshotOperationsLocked(); c.opMu.Unlock() }()
	if !exists {
		op, _, err = store.CreateSnapshotOperation(ctx, req.RequestID, "create", req.Name, fingerprint)
		if err != nil {
			return chunkstore.SnapshotOperation{}, err
		}
	}
	if op.State == "succeeded" || op.State == "refused" {
		return op, nil
	}
	c.opMu.Lock()
	if c.opClosed {
		c.opMu.Unlock()
		return chunkstore.SnapshotOperation{}, storage.ErrChunkLayerClosed
	}
	if _, queued := c.opJobs[op.ID]; queued {
		c.opMu.Unlock()
		return op, nil
	}
	c.opJobs[op.ID] = struct{}{}
	req.Labels = maps.Clone(req.Labels)
	c.opQueue <- snapshotOperationJob{volume: volume, request: req, operation: op}
	if !c.opStarted {
		c.opStarted = true
		go c.runSnapshotOperations()
	}
	c.opMu.Unlock()
	return op, nil
}

// Status reads only the durable receipt; observing never admits or resumes work.
func (c *chunkControl) readSnapshotOperation(ctx context.Context, volume, id, verb, target string, instance ...string) (chunkstore.SnapshotOperation, error) {
	if _, err := c.catalogVolume(volume); err != nil {
		return chunkstore.SnapshotOperation{}, err
	}
	if target != c.volume.ID.String() {
		return chunkstore.SnapshotOperation{}, layout.ErrIdentity
	}
	store, err := c.cat.Store(c.volume)
	if err != nil {
		return chunkstore.SnapshotOperation{}, err
	}
	if len(instance) > 1 {
		sequence, err := strconv.ParseUint(instance[1], 10, 64)
		if err != nil || sequence == 0 {
			return chunkstore.SnapshotOperation{}, chunkstore.ErrSnapshotOperationIntent
		}
		return store.ReadSnapshotOperationHandle(ctx, id, verb, instance[0], sequence)
	}
	op, found, err := store.ReadSnapshotOperation(ctx, id, verb)
	if err != nil {
		return chunkstore.SnapshotOperation{}, err
	}
	if !found {
		return chunkstore.SnapshotOperation{}, &chunkstore.CatalogError{Code: "operation_not_found", Message: "snapshot operation is not retained"}
	}
	if len(instance) > 0 && instance[0] != op.Instance {
		return chunkstore.SnapshotOperation{}, &chunkstore.CatalogError{Code: "operation_handle_mismatch", Message: "operation handle does not match the retained incarnation"}
	}
	return op, nil
}

func (c *chunkControl) maybeJoinSnapshotOperationsLocked() {
	if c.opClosed && c.opAdmissions == 0 && (!c.opStarted || c.opLoopDone) && !c.opJoinedClosed {
		close(c.opJoined)
		c.opJoinedClosed = true
	}
}

func (c *chunkControl) closeSnapshotOperations(ctx context.Context) error {
	c.opMu.Lock()
	if !c.opClosed {
		c.opClosed = true
		c.opCancel()
	}
	c.maybeJoinSnapshotOperationsLocked()
	done := c.opJoined
	c.opMu.Unlock()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (s *StatusServer) handleSnapshotOperationStatus(w http.ResponseWriter, r *http.Request) {
	if !s.chunkAdmit(w, r, http.MethodGet) {
		return
	}
	q := r.URL.Query()
	ctl := s.chunkTarget(w, q.Get("volume"))
	if ctl == nil {
		return
	}
	async, ok := ctl.(snapshotOperationExecutor)
	if !ok {
		writeChunkErr(w, http.StatusNotFound, codeNotFound, false, "operation status is unavailable")
		return
	}
	ctx, cancel := chunkContext(r, 0)
	defer cancel()
	op, err := async.readSnapshotOperation(ctx, q.Get("volume"), q.Get("request_id"), q.Get("verb"), q.Get("volume_id"), q.Get("instance"), q.Get("sequence"))
	if err != nil {
		var ce *chunkstore.CatalogError
		if errors.As(err, &ce) && ce.Code == "operation_not_found" {
			writeChunkErr(w, http.StatusNotFound, ce.Code, false, "%s", ce.Message)
			return
		}
		writeChunkFailure(w, err)
		return
	}
	writeChunkJSON(w, http.StatusOK, snapshotOperationPublicAnswer(q.Get("volume"), op))
}

func (c *chunkControl) runSnapshotOperations() {
	defer func() {
		c.opMu.Lock()
		clear(c.opJobs)
	drain:
		for {
			select {
			case <-c.opQueue:
			default:
				break drain
			}
		}
		c.opLoopDone = true
		c.maybeJoinSnapshotOperationsLocked()
		c.opMu.Unlock()
	}()
	for {
		select {
		case <-c.opCtx.Done():
			return
		case job := <-c.opQueue:
			if c.opCtx.Err() != nil {
				return
			}
			// One volume has one cut owner. Pending operations occupy bounded queue
			// entries, not one goroutine each waiting on the provider's mutex.
			_, _ = c.snapshotOperationAttempt(c.opCtx, job.volume, job.request, &job.operation)
			c.opMu.Lock()
			delete(c.opJobs, job.operation.ID)
			c.opMu.Unlock()
		}
	}
}
