package layout

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
)

const dropPageGolden = `{"version":1,"volume_id":"00000000000000000000000000000001","kind":"drop","producer":"cut-a","generation":42,"pages":1,"entries":["root/0000000000000000000000000000000000000000000000000000000000000000"]}`

func TestListPageGoldenAndContentBinding(t *testing.T) {
	id, err := ParseVolumeID("00000000000000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	// Fixed expected bytes are independent of the encoder under test.
	p := ListPage{VolumeID: id, Kind: ListDrop, Producer: "cut-a", Generation: 42, Pages: 1, Entries: []string{"root/" + strings.Repeat("0", 64)}}
	raw, err := p.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != dropPageGolden {
		t.Fatalf("format changed: %s", raw)
	}
	ref, err := p.Ref()
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeListPage([]byte(dropPageGolden), ref, id)
	if err != nil {
		t.Fatal(err)
	}
	again, err := decoded.Encode()
	if err != nil || !bytes.Equal(raw, again) {
		t.Fatalf("round trip: %s %v", again, err)
	}
	corrupted := bytes.Replace(raw, []byte(`"cut-a"`), []byte(`"cut-b"`), 1)
	if _, err := DecodeListPage(corrupted, ref, id); err == nil {
		t.Fatal("content-name corruption accepted")
	}
	other := idFor("other")
	if _, err := DecodeListPage(raw, ref, other); err == nil {
		t.Fatal("cross-volume page accepted")
	}
}

func TestListPageGoldenVectors(t *testing.T) {
	id, _ := ParseVolumeID("00000000000000000000000000000001")
	for _, tc := range []struct {
		name, hash string
		pages      uint32
	}{
		{"drop", "c63e99b5835669e4e46b4efb780e0a4fd4f55a088d78f9fb871d4caa0ed49294", 1},
		{"upload-intent", "d4ad26a9e72cfd6533188e130584ff12a45f3d402f4907a934e7ada0ad909db8", 1},
		{"delete-tail", "d30f6462321c2b060f6d3972bb01c8b70c978d3b46c1cd3752f393b429b0b548", 1},
		{"delete-head", "b6ad6d5f8d8f47fd9dd7c17b0184ae684949f7cf1f0bc13001b777e6b9b9c23a", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := os.ReadFile("testdata/list-page-v1/" + tc.name + ".json")
			if err != nil {
				t.Fatal(err)
			}
			ref := ListRef{Hash: tc.hash, Pages: tc.pages}
			p, err := DecodeListPage(raw, ref, id)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := p.Encode()
			if err != nil || !bytes.Equal(encoded, raw) {
				t.Fatalf("golden encoding changed: %s %v", encoded, err)
			}
			got, err := p.Ref()
			if err != nil || got != ref {
				t.Fatalf("golden content name: %+v %v", got, err)
			}
		})
	}
}

// Give each deliberately invalid document its own correct hash, so schema
// validation, not an unrelated hash mismatch, is what rejects it.
func TestListPageRefusesMalformedDocuments(t *testing.T) {
	id, _ := ParseVolumeID("00000000000000000000000000000001")
	z := strings.Repeat("0", 64)
	for name, raw := range map[string]string{
		"truncated":        dropPageGolden[:len(dropPageGolden)-1],
		"unknown field":    strings.Replace(dropPageGolden, `"version":1,`, `"version":1,"unexpected":1,`, 1),
		"duplicate field":  strings.Replace(dropPageGolden, `"version":1,`, `"version":1,"version":1,`, 1),
		"whitespace":       dropPageGolden + "\n",
		"unknown kind":     strings.Replace(dropPageGolden, `"kind":"drop"`, `"kind":"other"`, 1),
		"zero generation":  strings.Replace(dropPageGolden, `"generation":42`, `"generation":0`, 1),
		"bad next count":   strings.Replace(dropPageGolden, `"entries":`, `"next":{"hash":"`+z+`","pages":1},"entries":`, 1),
		"unbound delete":   strings.Replace(dropPageGolden, `"kind":"drop"`, `"kind":"snapshot-delete-intent"`, 1),
		"HEAD candidate":   strings.Replace(dropPageGolden, "root/"+z, "HEAD", 1),
		"list candidate":   strings.Replace(dropPageGolden, "root/"+z, "lists/"+z, 1),
		"wrong shard":      strings.Replace(dropPageGolden, "root/"+z, "pool/1/0-"+z, 1),
		"parent traversal": strings.Replace(dropPageGolden, "root/"+z, "root/../HEAD", 1),
		"duplicate name":   strings.Replace(dropPageGolden, `"root/`+z+`"`, `"root/`+z+`","root/`+z+`"`, 1),
		"unsorted names":   strings.Replace(dropPageGolden, `"root/`+z+`"`, `"root/`+strings.Repeat("1", 64)+`","root/`+z+`"`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			b := []byte(raw)
			ref := ListRef{Hash: Sum(append([]byte("swblock:list-page:v1\x00"), b...)).String(), Pages: 1}
			if _, err := DecodeListPage(b, ref, id); err == nil {
				t.Fatal("invalid page accepted")
			}
		})
	}
}

func TestListPageLimitsAndKinds(t *testing.T) {
	id, _ := ParseVolumeID("00000000000000000000000000000001")
	p := ListPage{VolumeID: id, Kind: ListDrop, Producer: "cut-a", Generation: 42, Pages: 1}
	for i := 0; i < MaxListPageEntries; i++ {
		p.Entries = append(p.Entries, fmt.Sprintf("pool/0/%d-%s", i, strings.Repeat("0", 64)))
	}
	// Codec requires lexical order, independent of numeric chunk order.
	sort.Strings(p.Entries)
	if _, err := p.Encode(); err != nil {
		t.Fatalf("entry ceiling refused: %v", err)
	}
	p.Entries = append(p.Entries, "root/"+strings.Repeat("0", 64))
	if _, err := p.Encode(); err == nil {
		t.Fatal("entry ceiling bypassed")
	}
	newer := bytes.Replace([]byte(dropPageGolden), []byte(`"version":1`), []byte(`"version":2`), 1)
	r := ListRef{Hash: Sum(append([]byte("swblock:list-page:v1\x00"), newer...)).String(), Pages: 1}
	if _, err := DecodeListPage(newer, r, id); !errors.Is(err, ErrListPageNewerVersion) {
		t.Fatalf("newer format not named: %v", err)
	}
	p = ListPage{VolumeID: id, Kind: ListSnapshotDeleteIntent, Producer: "delete-a", Generation: 42, Pages: 1, Target: &SnapshotTarget{Name: "daily", Gen: 8}, Entries: []string{"root/" + strings.Repeat("0", 64)}}
	if _, err := p.Encode(); err != nil {
		t.Fatal(err)
	}
	p.Target.Gen = 0
	if _, err := p.Encode(); err == nil {
		t.Fatal("legacy zero snapshot target accepted")
	}
	p.Target.Gen = 8
	p.Kind = ListUploadIntent
	if _, err := p.Encode(); err == nil {
		t.Fatal("upload intent confused with snapshot delete")
	}
}

func TestListReferenceCannotEscapeItsDirectory(t *testing.T) {
	if _, err := (ListRef{Hash: "../HEAD", Pages: 1}).Path(); err == nil {
		t.Fatal("unvalidated reference became a path")
	}
	r := ListRef{Hash: "c63e99b5835669e4e46b4efb780e0a4fd4f55a088d78f9fb871d4caa0ed49294", Pages: 1}
	p, err := r.Path()
	if err != nil || p != "lists/c63e99b5835669e4e46b4efb780e0a4fd4f55a088d78f9fb871d4caa0ed49294" {
		t.Fatalf("path: %q %v", p, err)
	}
	raw := []byte(dropPageGolden)
	id, _ := ParseVolumeID("00000000000000000000000000000001")
	r.Pages = 2
	if _, err := DecodeListPage(raw, r, id); err == nil {
		t.Fatal("HEAD page-count binding ignored")
	}
}

func decodeListControl(raw []byte, pages uint32) error {
	id, _ := ParseVolumeID("00000000000000000000000000000001")
	ref := ListRef{Hash: Sum(append([]byte("swblock:list-page:v1\x00"), raw...)).String(), Pages: pages}
	_, err := DecodeListPage(raw, ref, id)
	return err
}

func TestListPageTailAndDecrementChecksAreIndependent(t *testing.T) {
	early := []byte(strings.Replace(dropPageGolden, `"pages":1`, `"pages":2`, 1))
	// Ref pages2 matches the document. Its missing Next is the sole fault.
	if err := decodeListControl(early, 2); err == nil || !strings.Contains(err.Error(), "chain ends before its declared count") {
		t.Fatalf("early tail reached wrong check: %v", err)
	}
	bad := strings.Replace(dropPageGolden, `"pages":1`, `"pages":3`, 1)
	bad = strings.Replace(bad, `"entries":`, `"next":{"hash":"`+strings.Repeat("0", 64)+`","pages":1},"entries":`, 1)
	if err := decodeListControl([]byte(bad), 3); err == nil || !strings.Contains(err.Error(), "does not decrease by one") {
		t.Fatalf("decrement reached wrong check: %v", err)
	}
	id, _ := ParseVolumeID("00000000000000000000000000000001")
	for _, pages := range []uint32{2, 4096} {
		p := ListPage{VolumeID: id, Kind: ListDrop, Producer: "cut-a", Generation: 42, Pages: pages, Next: &ListRef{Hash: strings.Repeat("0", 64), Pages: pages - 1}, Entries: []string{"root/" + strings.Repeat("0", 64)}}
		raw, err := p.Encode()
		if err != nil {
			t.Fatalf("valid decrement%d: %v", pages, err)
		}
		if err := decodeListControl(raw, pages); err != nil {
			t.Fatalf("valid page boundary%d: %v", pages, err)
		}
	}
}

func TestListReferencePageCeilingsAreIndependent(t *testing.T) {
	for _, pages := range []uint32{0, 4097} {
		r := ListRef{Hash: "c63e99b5835669e4e46b4efb780e0a4fd4f55a088d78f9fb871d4caa0ed49294", Pages: pages}
		// No decoded-page mismatch can mask the reference's own bound here.
		if _, err := r.Path(); err == nil {
			t.Fatalf("invalid reference pages%d accepted", pages)
		}
	}
	for _, pages := range []uint32{1, 4096} {
		r := ListRef{Hash: "c63e99b5835669e4e46b4efb780e0a4fd4f55a088d78f9fb871d4caa0ed49294", Pages: pages}
		if _, err := r.Path(); err != nil {
			t.Fatalf("valid reference pages%d: %v", pages, err)
		}
	}
}

func TestListPageDecodeProducerAndEntryCeilings(t *testing.T) {
	for _, n := range []int{256, 257} {
		raw := []byte(strings.Replace(dropPageGolden, `"cut-a"`, `"`+strings.Repeat("a", n)+`"`, 1))
		err := decodeListControl(raw, 1)
		if n == 256 && err != nil {
			t.Fatalf("producer256 refused: %v", err)
		}
		if n == 257 && (err == nil || !strings.Contains(err.Error(), "list page producer")) {
			t.Fatalf("producer257 reached wrong check: %v", err)
		}
	}
	var entries []string
	for i := 0; i < 4097; i++ {
		entries = append(entries, fmt.Sprintf("pool/0/%d-%s", i, strings.Repeat("0", 64)))
	}
	sort.Strings(entries)
	for _, n := range []int{4096, 4097} {
		encoded, err := json.Marshal(entries[:n])
		if err != nil {
			t.Fatal(err)
		}
		raw := []byte(dropPageGolden[:strings.Index(dropPageGolden, `"entries":`)] + `"entries":` + string(encoded) + `}`)
		err = decodeListControl(raw, 1)
		if n == 4096 && err != nil {
			t.Fatalf("decode entries4096 refused: %v", err)
		}
		if n == 4097 && (err == nil || !strings.Contains(err.Error(), "list page entry count")) {
			t.Fatalf("decode entries4097 reached wrong check: %v", err)
		}
	}
}

func TestListPageRawByteLimitPrecedesParsingAndSchema(t *testing.T) {
	for _, size := range []int{1 << 20, (1 << 20) + 1} {
		producer := strings.Repeat("a", size-len(dropPageGolden)+len("cut-a"))
		raw := []byte(strings.Replace(dropPageGolden, `"cut-a"`, `"`+producer+`"`, 1))
		if len(raw) != size || !json.Valid(raw) {
			t.Fatal("control is not the exact-sized valid JSON document")
		}
		err := decodeListControl(raw, 1)
		want := "list page producer" // At the byte ceiling the later producer guard runs.
		if size > (1 << 20) {
			want = "list page exceeds byte limit"
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("bytes%d: %v; want early check %q", size, err, want)
		}
	}
}
