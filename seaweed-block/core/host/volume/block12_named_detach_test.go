package volume

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// detachingHolder is an epochHolder whose detach answers with result, last
// and err.
type detachingHolder struct {
	*epochHolder
	result storage.ChunkCutResult
	err    error
}

func (d *detachingHolder) DetachVolume(context.Context, string) (storage.ChunkCutResult, uint64, error) {
	return d.result, 7, d.err
}

// THE DETACH THROUGH THE ENTRY: a named volume's
// detach names (id, epoch) like every mutation; when the holder's OWN final
// write sealed the record (Detached, by this holder at this epoch), the
// answer reports the sealed (id, generation) and the process is told once,
// after the answer, so it can close its guests and exit 0. A failed detach (a
// refused write, or one whose answer was lost and could not be settled), a
// record made Detached by ANOTHER writer, or a result that is not Detached
// reports no seal and tells the process nothing: it never exits 0 for it.
func TestBlock12NamedDetachReportsTheSealAndTellsTheProcessOnce(t *testing.T) {
	ctx := context.Background()
	mf := chunkstore.NewMemFiler()
	cat, err := chunkstore.NewBCatalog(mf, mf.Blobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	id := res.Ref.ID.String()
	sealedHead := func(holder string, epoch uint64, state string) storage.ChunkCutResult {
		h := storage.ChunkHead{Gen: 9, Epoch: epoch, Holder: holder, State: state}
		if state == storage.ChunkHeadDetached {
			h.DetachedBy = &storage.ChunkDetachedBy{Holder: holder, Epoch: epoch, Gen: 9}
		}
		return storage.ChunkCutResult{H: 12, Head: h}
	}
	for _, c := range []struct {
		name   string
		result storage.ChunkCutResult
		err    error
		sealed string // "" = no seal, the process is told nothing
	}{
		{"its own accepted Detached write", sealedHead("a", 3, storage.ChunkHeadDetached), nil, id + ",9"},
		{"a refused or unsettled final write", storage.ChunkCutResult{}, errors.New("storage: HEAD publication confirmation: outcome unknown"), ""},
		{"Detached by another writer", sealedHead("b", 4, storage.ChunkHeadDetached), nil, ""},
		{"Detached by this holder name at another epoch", sealedHead("a", 2, storage.ChunkHeadDetached), nil, ""},
		{"a result that is not Detached", sealedHead("a", 3, ""), nil, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := &detachingHolder{epochHolder: &epochHolder{fakeChunkProvider: &fakeChunkProvider{}, epoch: 3}, result: c.result, err: c.err}
			var told []string
			s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", nil))
			s.EnableChunkControlEndpoint()
			s.SetChunkControl(NewNamedChunkControl(p, cat, res.Ref, func(sealed string) { told = append(told, sealed) }))
			w := serve(t, s, http.MethodPost, "/chunk/detach", `{"volumeID":"v1","timeoutMs":1000,"at":"`+id+`,3"}`, "")
			var answer map[string]any
			_ = json.Unmarshal(w.Body.Bytes(), &answer)
			got, _ := answer["sealed"].(string)
			if c.sealed == "" {
				if got != "" || len(told) != 0 {
					t.Fatalf("answer %d %s, process told %v; want no seal and nothing told", w.Code, w.Body.String(), told)
				}
				return
			}
			if w.Code != http.StatusOK || got != c.sealed {
				t.Fatalf("answer %d %s; want 200 with sealed %q", w.Code, w.Body.String(), c.sealed)
			}
			if len(told) != 1 || told[0] != c.sealed {
				t.Fatalf("the process was told %v; want once, %q", told, c.sealed)
			}
		})
	}
}

// gatedHolder is a detachingHolder whose detaches (plain and inline) wait
// for release, then answer, or answer the context's error if it ended.
type gatedHolder struct {
	*detachingHolder
	entered, release chan struct{}
}

func (g *gatedHolder) wait(ctx context.Context) (storage.ChunkCutResult, uint64, error) {
	close(g.entered)
	<-g.release
	if err := ctx.Err(); err != nil {
		return storage.ChunkCutResult{}, 0, err
	}
	return g.result, 7, g.err
}

func (g *gatedHolder) DetachVolume(ctx context.Context, _ string) (storage.ChunkCutResult, uint64, error) {
	return g.wait(ctx)
}

func (g *gatedHolder) DetachVolumePlain(ctx context.Context, _ string) (storage.ChunkCutResult, uint64, error) {
	return g.wait(ctx)
}

// THE SHUTDOWN FOLLOWS THE SEAL, NOT AN HTTP OBSERVATION:
// a plain detach whose client got 202 and NEVER
// POLLS, and an inline detach whose client DISCONNECTED while it ran, still
// seal; the process is told on the worker's confirmed completion, so the
// sealed holder does not stay up. An uncertain outcome tells nothing.
func TestBlock12NamedDetachTellsTheProcessWithNoObserver(t *testing.T) {
	ctx := context.Background()
	mf := chunkstore.NewMemFiler()
	cat, err := chunkstore.NewBCatalog(mf, mf.Blobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	own := storage.ChunkCutResult{H: 12, Head: storage.ChunkHead{Gen: 9, Epoch: 3, Holder: "a", State: storage.ChunkHeadDetached, DetachedBy: &storage.ChunkDetachedBy{Holder: "a", Epoch: 3, Gen: 9}}}
	for _, c := range []struct {
		name  string
		plain bool
		err   error
		told  bool
	}{
		{"a plain detach nobody polls", true, nil, true},
		{"an inline detach whose client left", false, nil, true},
		{"a plain detach whose outcome is unknown", true, errors.New("storage: HEAD publication confirmation: outcome unknown"), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			g := &gatedHolder{detachingHolder: &detachingHolder{epochHolder: &epochHolder{fakeChunkProvider: &fakeChunkProvider{}, epoch: 3}, result: own, err: c.err}, entered: make(chan struct{}), release: make(chan struct{})}
			told := make(chan string, 2)
			ctl := NewNamedChunkControl(g, cat, res.Ref, func(s string) { told <- s }).(*chunkControl)
			if c.plain {
				if _, err := ctl.startPlainDetach("v1", 2*time.Second, time.Time{}); err != nil {
					t.Fatal(err)
				}
				<-g.entered // admitted; the client never polls
			} else {
				s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", nil))
				s.EnableChunkControlEndpoint()
				s.SetChunkControl(ctl)
				rctx, leave := context.WithCancel(ctx)
				req := httptest.NewRequest(http.MethodPost, "/chunk/detach", strings.NewReader(`{"volumeID":"v1","timeoutMs":2000,"at":"`+res.Ref.ID.String()+`,3"}`)).WithContext(rctx)
				req.RemoteAddr = "127.0.0.1:5555"
				done := make(chan struct{})
				go func() { defer close(done); s.chunkMux().ServeHTTP(httptest.NewRecorder(), req) }()
				<-g.entered
				leave() // the client is gone while the detach runs
				close(g.release)
				<-done
				g.release = nil
			}
			if g.release != nil {
				close(g.release)
			}
			wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			select {
			case s := <-told:
				if !c.told || s != res.Ref.ID.String()+",9" {
					t.Fatalf("the process was told %q; want told=%t with the seal", s, c.told)
				}
			case <-wctx.Done():
				if c.told {
					t.Fatal("the sealed holder was never told: it stays up")
				}
			}
		})
	}
}
