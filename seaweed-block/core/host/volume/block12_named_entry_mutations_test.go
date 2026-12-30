package volume

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// epochHolder is a chunk provider that knows the holder it attached as: the
// record's epoch of this process's accepted claim or restart write.
type epochHolder struct {
	*fakeChunkProvider
	epoch uint64
}

func (e *epochHolder) LayoutHolder(context.Context, string) (layout.HolderID, error) {
	return layout.HolderID{Epoch: e.epoch, Holder: "a", ClaimID: "k-a"}, nil
}

// The gate of a named volume's entry: the
// entry matches a request to its volume by name, so EVERY MUTATION of a named
// volume NAMES THE INCARNATION IT IS AIMED AT: (id, THE RECORD's EPOCH of this
// process's accepted claim or restart write). The epoch is in the record: a
// claim increments it, a restart and a detach keep it; the start line prints
// it. The process's command line (--at) is NOT the token: it names the version
// a claim opens, and an old command line can be run again.
//
//   - absent: 409 named_request_unchecked, zero effects;
//   - present but null or empty, or not "<id>,<epoch>": 400, zero effects;
//   - another epoch (an earlier incarnation, or the start version from argv),
//     or another id: 409 named_incarnation_mismatch, zero effects, and the
//     answer NAMES THE CURRENT INCARNATION;
//   - (id, this epoch): the request goes on to the entry as before;
//   - a control whose provider cannot name its holder lets no mutation through;
//   - reads are not gated.
func TestBlock12NamedEntryMutationsNameTheIncarnation(t *testing.T) {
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
	current := id + ",3"   // the record's epoch of this process's claim
	startArgv := id + ",5" // the version its command line opened: not the token
	previous := id + ",2"
	another, _ := layout.NewVolumeID()
	p := &epochHolder{fakeChunkProvider: &fakeChunkProvider{}, epoch: 3}
	s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", nil))
	s.EnableChunkControlEndpoint()
	s.SetChunkControl(newNamedControlForTest(p, cat, res.Ref))
	rights := &fakeRights{address: "127.0.0.1:4420"}
	s.SetVolumeRights(rights)
	record := func() string {
		t.Helper()
		h, _, err := cat.ReadHead(ctx, res.Ref)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := h.Encode()
		return string(b)
	}
	before := record()
	post := func(route, fields string) (int, string, string) {
		t.Helper()
		w := serve(t, s, http.MethodPost, route, `{"volumeID":"v1"`+fields+`}`, "")
		var answer struct{ Code, Message string }
		_ = json.Unmarshal(w.Body.Bytes(), &answer)
		return w.Code, answer.Code, answer.Message
	}
	routes := map[string]string{ // each route's own fields, so the request is well formed
		"/chunk/detach":          `,"plain":true,"timeoutMs":1000`,
		"/chunk/attach":          `,"expect":"none","host":"h"`,
		"/chunk/save":            `,"right":"c.1"`,
		"/chunk/sync":            `,"right":"c.1"`,
		"/chunk/cut":             ``,
		"/chunk/schedule/now":    ``,
		"/chunk/snapshot/delete": `,"name":"s","gen":3`,
		"/chunk/snapshot":        `,"name":"s","requestID":"r1"`,
	}
	for route, fields := range routes {
		if status, code, _ := post(route, fields); status != http.StatusConflict || code != "named_request_unchecked" {
			t.Errorf("%s with no token: %d %s; want 409 named_request_unchecked", route, status, code)
		}
		for what, token := range map[string]string{"an earlier incarnation's epoch": previous, "the start version from argv": startArgv, "another id": another.String() + ",3"} {
			status, code, msg := post(route, fields+`,"at":"`+token+`"`)
			if status != http.StatusConflict || code != "named_incarnation_mismatch" || !strings.Contains(msg, current) {
				t.Errorf("%s with %s: %d %s %q; want 409 named_incarnation_mismatch naming the current incarnation %s", route, what, status, code, msg, current)
			}
		}
		for what, field := range map[string]string{"null": `,"at":null`, "empty": `,"at":""`, "no version": `,"at":"not-a-version"`, "a number": `,"at":3`} {
			if status, code, _ := post(route, fields+field); status != http.StatusBadRequest {
				t.Errorf("%s with at %s: %d %s; want 400 (refused by its presence)", route, what, status, code)
			}
		}
	}
	if len(rights.calls) != 0 || p.cuts != 0 || len(p.kicks) != 0 || record() != before {
		t.Fatalf("a refused mutation reached the provider (%d cuts, %d kicks) or the record changed", p.cuts, len(p.kicks))
	}
	// (id, this epoch): the request passes the gate and meets the entry as
	// before (this fake provider has no schedule, so the entry says so).
	if status, code, _ := post("/chunk/schedule/now", `,"at":"`+current+`"`); status != http.StatusConflict || code != "schedule_not_running" {
		t.Fatalf("the schedule's now with (id, the record's epoch): %d %s; want it past the gate (schedule_not_running from the entry itself)", status, code)
	}
	if _, code, _ := post("/chunk/snapshot/delete", `,"name":"s","gen":3,"at":"`+current+`"`); code != "not_holder" {
		t.Fatalf("the snapshot delete with (id, the record's epoch): %s; want it past the gate (not_holder from the entry itself: this test binds nothing)", code)
	}
	// A read is served with no token.
	if w := serve(t, s, http.MethodGet, "/chunk/snapshots?volume=v1", "", ""); w.Code != http.StatusOK {
		t.Fatalf("listing the snapshots of a named volume: %d %s; want it served", w.Code, w.Body.String())
	}

	// A control whose provider cannot name its holder lets nothing through.
	s.SetChunkControl(newNamedControlForTest(&fakeChunkProvider{}, cat, res.Ref))
	if status, code, _ := post("/chunk/schedule/now", `,"at":"`+current+`"`); status != http.StatusConflict || code != "named_request_unchecked" {
		t.Fatalf("a named control that cannot name its holder, the schedule's now with a token: %d %s; want 409 named_request_unchecked", status, code)
	}
}

// An unnamed volume's requests are exactly as they were: an "at" field is
// refused as an unknown field, and a request without it is not gated.
func TestBlock12UnnamedEntryRequestsAreAsTheyWere(t *testing.T) {
	mf := chunkstore.NewMemFiler()
	cat, err := chunkstore.NewBCatalog(mf, mf.Blobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	id, _ := layout.ParseVolumeID("00112233445566778899aabbccddeeff")
	s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", nil))
	s.EnableChunkControlEndpoint()
	s.SetChunkControl(NewChunkControl(&fakeChunkProvider{}, cat, chunkstore.VolumeRef{Name: "v1", ID: id}))
	// Refused by PRESENCE: a value, null, or empty is the unknown field.
	for _, field := range []string{`"00112233445566778899aabbccddeeff,1"`, `null`, `""`} {
		for _, route := range []string{"/chunk/schedule/now", "/chunk/cut"} {
			w := serve(t, s, http.MethodPost, route, `{"volumeID":"v1","at":`+field+`}`, "")
			if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), `unknown field \"at\"`) {
				t.Fatalf("an unnamed volume's %s with at %s: %d %s; want 400, unknown field", route, field, w.Code, w.Body.String())
			}
		}
	}
	var answer struct{ Code string }
	w := serve(t, s, http.MethodPost, "/chunk/schedule/now", `{"volumeID":"v1"}`, "")
	_ = json.Unmarshal(w.Body.Bytes(), &answer)
	if answer.Code != "schedule_not_running" {
		t.Fatalf("an unnamed volume's request with no at field: %d %s; want it at the entry as before", w.Code, w.Body.String())
	}
}

// newNamedControlForTest builds a named volume's control as the process does.
func newNamedControlForTest(p ChunkProvider, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef) ChunkControl {
	return NewNamedChunkControl(p, cat, ref, nil)
}
