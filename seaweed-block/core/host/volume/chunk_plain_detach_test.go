package volume

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"net/http"
	"strings"
	"testing"
	"time"
)

type plainDetachControl struct {
	*fakeChunkControl
	plainCalls int
}

func (c *plainDetachControl) DetachPlain(ctx context.Context, id string) (ChunkDetachResponse, error) {
	c.plainCalls++
	return c.fakeChunkControl.Detach(ctx, id)
}
func TestChunkDetachPlainFieldDispatch(t *testing.T) {
	c := &plainDetachControl{fakeChunkControl: &fakeChunkControl{detach: ChunkDetachResponse{VolumeID: "v1"}}}
	s := chunkServer(t, c, true)
	for _, body := range []string{`{"volumeID":"v1"}`, `{"volumeID":"v1","plain":false}`} {
		w := serve(t, s, http.MethodPost, "/chunk/detach", body, "")
		if w.Code != 200 || c.plainCalls != 0 {
			t.Fatalf("ordinary request changed: %d %s plain=%d", w.Code, w.Body, c.plainCalls)
		}
	}
	// A plain detach runs on a handle (which replaced the one-request plain
	// detach): a control without handles refuses it as unsupported, before
	// any provider call.
	w := serve(t, s, http.MethodPost, "/chunk/detach", `{"volumeID":"v1","plain":true,"timeoutMs":60000}`, "")
	if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "plain_detach_unsupported") || c.plainCalls != 0 {
		t.Fatalf("observed plain request without handles: %d %s plain=%d, want 409 plain_detach_unsupported", w.Code, w.Body, c.plainCalls)
	}
}

type plainDetachProvider struct {
	*fakeChunkProvider
	plainCalls int
	err        error
}

func (p *plainDetachProvider) DetachVolumePlain(ctx context.Context, id string) (storage.ChunkCutResult, uint64, error) {
	p.plainCalls++
	if p.err != nil {
		return storage.ChunkCutResult{}, 0, p.err
	}
	return p.DetachVolume(ctx, id)
}
func TestChunkDetachPlainAdapterAndBusyResponse(t *testing.T) {
	p := &plainDetachProvider{fakeChunkProvider: &fakeChunkProvider{detach: storage.ChunkCutResult{H: 9, Head: storage.ChunkHead{Gen: 3, Epoch: 2, State: storage.ChunkHeadDetached}}, last: 9}}
	s := chunkServer(t, NewChunkControl(p, nil, chunkstore.VolumeRef{}), true)
	w := serve(t, s, http.MethodPost, "/chunk/detach", `{"volumeID":"v1","plain":true,"timeoutMs":60000}`, "")
	if w.Code != 200 || p.plainCalls != 1 {
		t.Fatalf("plain adapter: %d %s calls=%d", w.Code, w.Body, p.plainCalls)
	}
	// A fresh control: the completed detach keeps its handle, and the one
	// detach slot, until its retention ends.
	p.err = errors.Join(durable.ErrPlainDetachBusy, errors.New("held I/O"))
	s = chunkServer(t, NewChunkControl(p, nil, chunkstore.VolumeRef{}), true)
	w = serve(t, s, http.MethodPost, "/chunk/detach", `{"volumeID":"v1","plain":true,"timeoutMs":60000}`, "")
	if w.Code != 409 {
		t.Fatalf("busy status: %d %s", w.Code, w.Body)
	}
	var body struct {
		Code      string `json:"code"`
		Retryable bool   `json:"retryable"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body.Code != "plain_detach_busy" || !body.Retryable {
		t.Fatalf("busy classification: %s %v", w.Body, err)
	}
}

// A plain detach window past the representable range (with its observation
// slack) is refused before any handle or provider call; the largest
// representable one is admitted.
func TestChunkPlainDetachWindowOutOfRangeIsRefusedBeforeWork(t *testing.T) {
	p := &plainDetachProvider{fakeChunkProvider: &fakeChunkProvider{detach: storage.ChunkCutResult{H: 9, Head: storage.ChunkHead{Gen: 3, Epoch: 2, State: storage.ChunkHeadDetached}}, last: 9}}
	c := NewChunkControl(p, nil, chunkstore.VolumeRef{}).(*chunkControl)
	s := chunkServer(t, c, true)
	largest := ((1<<63 - 1) - int64(manualCutObservationSlack)) / int64(time.Millisecond)
	w := serve(t, s, http.MethodPost, "/chunk/detach", fmt.Sprintf(`{"volumeID":"v1","plain":true,"timeoutMs":%d}`, largest+1), "")
	c.opMu.Lock()
	handles := len(c.cuts)
	c.opMu.Unlock()
	if w.Code != http.StatusBadRequest || p.plainCalls != 0 || handles != 0 {
		t.Fatalf("window past the range: %d %s, %d calls, %d handles; want 400 and nothing started", w.Code, w.Body, p.plainCalls, handles)
	}
	w = serve(t, s, http.MethodPost, "/chunk/detach", fmt.Sprintf(`{"volumeID":"v1","plain":true,"timeoutMs":%d}`, largest), "")
	if w.Code != http.StatusOK || p.plainCalls != 1 {
		t.Fatalf("largest window: %d %s, %d calls; want admitted", w.Code, w.Body, p.plainCalls)
	}
}

// A plain detach answers in the versioned cut API, as its handle's polls do.
func TestChunkPlainDetachAnswersCarryTheCutAPIVersion(t *testing.T) {
	p := &plainDetachProvider{fakeChunkProvider: &fakeChunkProvider{detach: storage.ChunkCutResult{H: 9, Head: storage.ChunkHead{Gen: 3, Epoch: 2, State: storage.ChunkHeadDetached}}, last: 9}}
	s := chunkServer(t, NewChunkControl(p, nil, chunkstore.VolumeRef{}), true)
	w := serve(t, s, http.MethodPost, "/chunk/detach", `{"volumeID":"v1","plain":true,"timeoutMs":60000}`, "")
	var body struct {
		Version *int `json:"apiVersion"`
	}
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &body) != nil || body.Version == nil || *body.Version != chunkstore.CutAPIVersion {
		t.Fatalf("plain detach answer: %d %s, want apiVersion %d", w.Code, w.Body, chunkstore.CutAPIVersion)
	}
}
