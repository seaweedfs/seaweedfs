package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// hostAlone is a host with no master: its volume and replica, no line.
type hostAlone struct{}

func (hostAlone) Projection() frontend.Projection {
	return frontend.Projection{VolumeID: "v1", ReplicaID: "r1", Healthy: true}
}

func restoreTokenProvider(t *testing.T, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, host string) *durable.DurableProvider {
	t.Helper()
	p, err := durable.NewDurableProvider(durable.ProviderConfig{
		Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16, ChunkHolder: host,
		ChunkEndpoint:      layout.Endpoint{Data: "127.0.0.1:3260", Control: "127.0.0.1:3261"},
		ChunkLayoutHeadFor: func(string) (layout.StartStore, error) { return cat.Store(ref) },
		ChunkLayoutRemoteFor: func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
			return chunkstore.NewLayoutRemote(cat, ref, me)
		},
	}, hostAlone{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	return p
}

// THE RESTORE IS A CLAIM BY A NEW HOLDER: THE TOKEN MOVES WITH IT.
// The control entry's token is
// (id, the record's epoch of this process's opening write). The dead holder
// A's process printed (id, e). After a REAL restore on T the record's epoch
// is e + 1, so a request carrying A's token, at T's own entry, answers 409
// named_incarnation_mismatch naming the current incarnation, with zero
// effects: no cut, no record write. The restored holder's own token passes
// the gate and cuts.
func TestBlock12ARestoreMovesTheControlToken(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	mf := chunkstore.NewMemFiler()
	cat, err := chunkstore.NewBCatalog(mf, mf.Blobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	ref := res.Ref
	born, _, err := cat.ReadHead(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}

	// A claims, writes, cuts and is gone with no detach.
	a := restoreTokenProvider(t, cat, ref, "srv-a")
	if err := a.OpenAt(ctx, "v1", layout.At{VolumeID: born.VolumeID, Gen: born.Gen}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Backend("v1").Write(ctx, 0, bytes.Repeat([]byte{0x5a}, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := a.CutVolume(ctx, "v1", 0); err != nil {
		t.Fatal(err)
	}
	mine, err := a.LayoutHolder(ctx, "v1")
	if err != nil {
		t.Fatal(err)
	}
	_ = a.Close()
	dead, _, err := cat.ReadHead(ctx, ref)
	if err != nil || dead.State != layout.StateLive || dead.Holder != "srv-a" || dead.Epoch != mine.Epoch {
		t.Fatalf("setup: the dead holder's record %+v (%v); want Live, held by srv-a at its epoch %d", dead, err, mine.Epoch)
	}
	id := dead.VolumeID.String()
	deadToken := fmt.Sprintf("%s,%d", id, dead.Epoch)

	// The real restore on T.
	p := restoreTokenProvider(t, cat, ref, "srv-t")
	r := layout.Restore{At: layout.At{VolumeID: dead.VolumeID, Gen: dead.Gen}, History: dead.History(), OldHolder: "srv-a", Fenced: layout.FencedOff}
	if err := p.RecoverAt(ctx, "v1", r); err != nil {
		t.Fatalf("the restore: %v", err)
	}
	now, _, err := cat.ReadHead(ctx, ref)
	if err != nil || now.Epoch != dead.Epoch+1 || now.Holder != "srv-t" {
		t.Fatalf("the restored record: epoch %d holder %q (%v); want epoch %d, srv-t", now.Epoch, now.Holder, err, dead.Epoch+1)
	}
	current := fmt.Sprintf("%s,%d", id, now.Epoch)

	s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", nil))
	s.EnableChunkControlEndpoint()
	s.SetChunkControl(NewNamedChunkControl(p, cat, ref, nil))
	record := func() string {
		t.Helper()
		h, _, err := cat.ReadHead(ctx, ref)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := h.Encode()
		return string(b)
	}
	post := func(route, fields string) (int, string, string) {
		t.Helper()
		w := serve(t, s, http.MethodPost, route, `{"volumeID":"v1"`+fields+`}`, "")
		var answer struct{ Code, Message string }
		_ = json.Unmarshal(w.Body.Bytes(), &answer)
		return w.Code, answer.Code, answer.Message
	}
	before := record()
	for route, fields := range map[string]string{
		"/chunk/detach":          `,"plain":true,"timeoutMs":1000`,
		"/chunk/cut":             ``,
		"/chunk/schedule/now":    ``,
		"/chunk/snapshot/delete": `,"name":"s","gen":3`,
		"/chunk/snapshot":        `,"name":"s","requestID":"r1"`,
	} {
		status, code, msg := post(route, fields+`,"at":"`+deadToken+`"`)
		if status != http.StatusConflict || code != "named_incarnation_mismatch" || !strings.Contains(msg, current) {
			t.Errorf("%s with the dead holder's token %s: %d %s %q; want 409 named_incarnation_mismatch naming the current incarnation %s", route, deadToken, status, code, msg, current)
		}
	}
	if got := record(); got != before {
		t.Fatalf("a request with the dead holder's token changed the record:\n before %s\n after  %s", before, got)
	}

	// The restored holder's own token passes the gate: its cut is taken.
	if _, err := p.Backend("v1").Write(ctx, 4096, bytes.Repeat([]byte{0x3c}, 4096)); err != nil {
		t.Fatal(err)
	}
	if status, code, msg := post("/chunk/cut", `,"at":"`+current+`"`); status != http.StatusOK && status != http.StatusAccepted {
		t.Fatalf("the cut with the restored holder's token %s: %d %s %q; want it past the gate (taken, or accepted and in progress)", current, status, code, msg)
	}
	var h layout.Head
	cutCtx, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	if err := waits.Poll(cutCtx, "the restored holder's cut lands in the record", 20*time.Millisecond, func(c context.Context) (bool, error) {
		var rerr error
		h, _, rerr = cat.ReadHead(c, ref)
		return rerr == nil && h.Gen > now.Gen, rerr
	}); err != nil {
		t.Fatal(err)
	}
	if h.Gen <= now.Gen || h.Epoch != now.Epoch || h.History() != now.History() {
		t.Fatalf("after the restored holder's cut: gen %d epoch %d history %d; want the generation above %d, epoch %d and history %d kept", h.Gen, h.Epoch, h.History(), now.Gen, now.Epoch, now.History())
	}
}
