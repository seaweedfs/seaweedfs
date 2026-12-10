package s3tables

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

type fenceHoldKey struct{}

// errNeedsFence is what a handler returns, having written no response, when
// the table it is about to change has row ingestion enabled and the request
// holds no fence on it. withIngestFence then takes the fence and runs the
// handler again.
type errNeedsFence struct {
	path  string
	table IngestState
}

func (e *errNeedsFence) Error() string {
	return "the change needs the ingestion fence of " + e.path
}

func isNeedsFence(err error) bool {
	var need *errNeedsFence
	return errors.As(err, &need)
}

// ingestGate is called by a handler after it authorized a change to the
// table record at tablePath, with the attributes the change is based on. It
// returns the fence the request holds on an enabled table, nil for a table
// without row ingestion, and errNeedsFence for an enabled table the request
// holds no fence on.
func ingestGate(ctx context.Context, tablePath string, extended map[string][]byte) (*FenceHold, error) {
	table, enabled := EnabledIngestState(extended)
	if !enabled {
		return nil, nil
	}
	hold, _ := ctx.Value(fenceHoldKey{}).(*FenceHold)
	if hold == nil || hold.Path != tablePath {
		return nil, &errNeedsFence{path: tablePath, table: table}
	}
	if _, err := hold.Check(extended); err != nil {
		return nil, err
	}
	return hold, nil
}

// withIngestFence runs handle, a change of one table record, inside the
// closing handshake when the table has row ingestion enabled. The first run
// authorizes and stops at the gate with errNeedsFence; the fence is then
// closed, waiting for pending rows unless deleting, and handle runs again
// holding it, reading everything afresh. Afterwards the fence is released
// where the record now is; a delete that removed the record discards the
// channel instead.
func (h *S3TablesHandler) withIngestFence(w http.ResponseWriter, r *http.Request, filerClient FilerClient, deleting bool, handle func(w http.ResponseWriter, r *http.Request) error) error {
	body, err := io.ReadAll(io.LimitReader(r.Body, MaxRequestBodySize+1))
	r.Body.Close()
	if err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, fmt.Sprintf("failed to read request body: %v", err))
		return err
	}
	run := func(ctx context.Context) error {
		attempt := r.WithContext(ctx)
		attempt.Body = io.NopCloser(bytes.NewReader(body))
		return handle(w, attempt)
	}
	err = run(r.Context())
	var need *errNeedsFence
	if !errors.As(err, &need) {
		return err
	}
	var hold *FenceHold
	err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		var err error
		hold, err = CloseFence(r.Context(), client, need.path, need.table, h.getAccountID(r), deleting, IngestDrainWait)
		return err
	})
	if errors.Is(err, ErrIngestNotEnabled) {
		// disabled meanwhile: the change needs no fence any more
		if err = run(r.Context()); isNeedsFence(err) {
			h.writeError(w, http.StatusConflict, ErrCodeConflict, "table changed during the request, retry the request")
		}
		return err
	}
	if err != nil {
		h.writeFenceError(w, err)
		return err
	}
	err = run(context.WithValue(r.Context(), fenceHoldKey{}, hold))
	if isNeedsFence(err) {
		// the record moved under another name meanwhile
		h.writeError(w, http.StatusConflict, ErrCodeConflict, "table changed during the request, retry the request")
	}
	finishErr := filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		ctx, cancel := fenceCleanupContext(r.Context())
		defer cancel()
		if deleting && err == nil {
			channels, chErr := registeredIngestChannels()
			if chErr != nil {
				return chErr
			}
			return channels.Discard(ctx, client, hold.Entry)
		}
		return ReleaseFence(ctx, client, hold.Path, hold.State)
	})
	if finishErr != nil {
		glog.Warningf("finish the ingestion fence of %s at %d: %v", hold.Path, hold.State.Fence.Epoch, finishErr)
	}
	return err
}

// discardDisabledChannel discards the channel a deleted table kept closed
// after its row ingestion was disabled. A table whose fence never moved
// was never enabled and has none.
func discardDisabledChannel(ctx context.Context, filerClient FilerClient, table *filer_pb.Entry) {
	state, err := ingestStateOf(table)
	if err != nil || state.Fence.Epoch == 0 {
		return
	}
	channels, err := registeredIngestChannels()
	if err == nil {
		err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			ctx, cancel := fenceCleanupContext(ctx)
			defer cancel()
			return channels.Discard(ctx, client, table)
		})
	}
	if err != nil {
		glog.Warningf("discard the channel of deleted table %s: %v", state.LockName(), err)
	}
}

func (h *S3TablesHandler) writeFenceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrConcurrentUpdate):
		h.writeError(w, http.StatusConflict, ErrCodeConflict, err.Error())
	case errors.Is(err, filer_pb.ErrNotFound):
		h.writeError(w, http.StatusNotFound, ErrCodeNoSuchTable, "table not found")
	default:
		h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, fmt.Sprintf("row ingestion fence: %v", err))
	}
}
