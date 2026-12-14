package layout

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// These bytes are independent of headDoc: changing the codec cannot silently
// change the reserved ProducerSeam representation.
const reservedHeadPrefix = `{"version":1,"volume_id":"00112233445566778899aabbccddeeff","epoch":1,"holder":"a","claim_id":"k","activity":{"kind":"idle"},"position":0`

func reservedListsGolden() string {
	return reservedHeadPrefix + `,"lists":[{"ref":{"hash":"` + strings.Repeat("1", 64) + `","pages":1},"kind":"upload-intent","producer":"upload","generation":1},{"ref":{"hash":"` + strings.Repeat("2", 64) + `","pages":2},"kind":"drop","producer":"cut","generation":2},{"ref":{"hash":"` + strings.Repeat("3", 64) + `","pages":1},"kind":"snapshot-delete-intent","producer":"delete","generation":3,"target":{"name":"daily","gen":1}}]}`
}

func TestReservedListsDoNotBecomeCompatibilitySweepCandidates(t *testing.T) {
	ctx := context.Background()
	s, c, p := chainFixture(t)
	if _, err := StageListPage(ctx, s, me, "s1", p); err != nil {
		t.Fatal(err)
	}
	if _, err := RunAbort(ctx, s, me, "s1", CauseSessionRollback); err != nil {
		t.Fatal(err)
	}
	if _, err := RunBeginClean(ctx, s, me, "clean"); err != nil {
		t.Fatal(err)
	}
	// Deliberately no active List: this binary must not infer that the page
	// is abandoned, nor read/consume the future producer's reserved chains.
	s.h.Lists = []ListCursor{c}
	before := s.h.clone()
	out, err := NewCleaner(s, nil, s, me, "clean").Page(ctx, ListDir, 0, []string{c.Ref.Hash})
	path, _ := c.Ref.Path()
	if err != nil || len(out.Names) != 0 || out.After != path {
		t.Fatalf("reserved retirement: %+v %v", out, err)
	}
	assertReservedLists(t, before, *s.h)
	if meta, found, err := s.Stat(ctx, path); err != nil || !found || meta.Mark != "" {
		t.Fatalf("reserved page changed: %+v %v %v", meta, found, err)
	}
}

func reservedListsFixture(t *testing.T) []ListCursor {
	t.Helper()
	id, _ := ParseVolumeID("00112233445566778899aabbccddeeff")
	h, err := DecodeHead([]byte(reservedListsGolden()), 9, id)
	if err != nil {
		t.Fatal(err)
	}
	return h.Lists
}

func assertReservedLists(t *testing.T, before, after Head) {
	t.Helper()
	a, _ := json.Marshal(before.Lists)
	b, _ := json.Marshal(after.Lists)
	if !bytes.Equal(a, b) {
		t.Fatalf("reserved lists changed: %s -> %s", a, b)
	}
}

func TestReservedListsValidationAndClone(t *testing.T) {
	h := idleHead()
	h.Version = HeadVersion1
	h.Lists = reservedListsFixture(t)
	// A cursor pins its chain's first generation, not the latest HEAD write.
	h.Gen = 99
	h.List = (&ListCursor{Ref: ListRef{Hash: strings.Repeat("4", 64), Pages: 1}, Kind: ListDrop, Producer: "primary", Generation: 1}).clone()
	raw, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeHead(raw, h.Gen, h.VolumeID); err != nil {
		t.Fatal(err)
	}
	tests := map[string]func(*Head){
		"four additional": func(h *Head) {
			extra := *h.List.clone()
			extra.Ref.Hash = strings.Repeat("5", 64)
			h.Lists = append(h.Lists, extra)
		},
		"repeated additional ref": func(h *Head) { h.Lists[1].Ref = h.Lists[0].Ref },
		"repeated primary ref":    func(h *Head) { h.Lists[1].Ref = h.List.Ref },
		"legacy":                  func(h *Head) { h.Version = 0; h.List = nil },
		"hash":                    func(h *Head) { h.Lists[0].Ref.Hash = "bad" },
		"pages":                   func(h *Head) { h.Lists[0].Ref.Pages = 0 },
		"kind":                    func(h *Head) { h.Lists[0].Kind = "unknown" },
		"producer":                func(h *Head) { h.Lists[0].Producer = "" },
		"generation":              func(h *Head) { h.Lists[0].Generation = 0 },
		"target":                  func(h *Head) { h.Lists[2].Target.Gen = 0 },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			bad := h.clone()
			mutate(&bad)
			if _, err := bad.Encode(); !errors.Is(err, ErrMalformed) {
				t.Fatalf("encode: %v", err)
			}
			// Marshal headDoc directly to test decoder validation independently of Encode.
			d := headDoc{Version: bad.Version, VolumeID: bad.VolumeID.String(), Epoch: bad.Epoch, Holder: bad.Holder, ClaimID: bad.ClaimID, Activity: bad.Activity, List: bad.List, Lists: bad.Lists}
			b, err := json.Marshal(d)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodeHead(b, bad.Gen, bad.VolumeID); !errors.Is(err, ErrMalformed) {
				t.Fatalf("decode: %v", err)
			}
		})
	}
	legacyEmpty := strings.Replace(reservedHeadPrefix, `"version":1,`, "", 1) + `,"lists":[]}`
	if _, err := DecodeHead([]byte(legacyEmpty), 9, h.VolumeID); !errors.Is(err, ErrMalformed) {
		t.Fatalf("legacy empty lists: %v", err)
	}
}

func TestReservedListsCloneDoesNotAlias(t *testing.T) {
	h := idleHead()
	h.Version, h.Lists = HeadVersion1, reservedListsFixture(t)
	raw, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	cloned := h.clone()
	cloned.Lists[0].Producer = "changed"
	cloned.Lists[2].Target.Name = "changed"
	after, err := h.Encode()
	if err != nil || !bytes.Equal(raw, after) {
		t.Fatalf("clone aliases original: %s, %v", after, err)
	}
}

func TestReservedListsGoldenBytes(t *testing.T) {
	id, err := ParseVolumeID("00112233445566778899aabbccddeeff")
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{reservedHeadPrefix + `}`, reservedListsGolden()} {
		h, err := DecodeHead([]byte(raw), 9, id)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := h.Encode()
		if err != nil || !bytes.Equal(encoded, []byte(raw)) {
			t.Fatalf("round trip: %s, %v", encoded, err)
		}
	}
}
