package layout

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
)

// A named volume's first record, straight from NamedBirth, is the record the
// create writes: valid, Detached on the canonical empty root, which a reader
// derives without any fetch. Any other missing root stays an error.
func TestNamedBirthIsDetachedOnTheEmptyRoot(t *testing.T) {
	h := namedRecord(t, "v")
	if err := h.check(); err != nil {
		t.Fatalf("NamedBirth record refused by its own validation: %v", err)
	}
	if h.State != StateDetached || h.Current == nil || *h.Current != EmptyRoot || h.Holder != "" {
		t.Fatalf("NamedBirth: state %q, current %v, holder %q; want Detached, %s, none", h.State, h.Current, h.Holder, EmptyRoot)
	}
	b := encoded(t, h)
	got, _, err := DecodeNamedHead(b, h.Gen, nil)
	if err != nil || !reflect.DeepEqual(got, h) {
		t.Fatalf("round trip: %+v %v; want %+v", got, err, h)
	}
}

func TestEmptyRootIsDerivedOnlyThere(t *testing.T) {
	var fetches atomic.Int32
	fetch := func(context.Context, string) ([]byte, bool, error) { fetches.Add(1); return nil, false, nil }
	rd, err := NewNamedReader("/blocks/"+NamedObjectsDir, idFor("v"), fetch) // the derivation is a named volume's only
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	if err := rd.EachRef(context.Background(), EmptyRoot, AllShards, func(uint64, Ref) bool { n++; return true }); err != nil || n != 0 || fetches.Load() != 0 {
		t.Fatalf("cold read of the empty root: %v, %d refs, %d fetches; want ok, 0, 0", err, n, fetches.Load())
	}
	other := RootName{Hash: Sum([]byte("not written")), SessionGen: 3}
	if _, err := rd.Open(context.Background(), other); err == nil || fetches.Load() != 1 {
		t.Fatalf("a missing ordinary root: %v after %d fetches; want an error after 1", err, fetches.Load())
	}
	// Derived at the root loader and only there: no other product code names it.
	files, _ := filepath.Glob("*.go")
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		uses := strings.Count(string(b), "EmptyRoot")
		want := map[string]int{"head.go": 3, "read.go": 1, "published.go": 1}[f] // head.go: its doc, its var, NamedBirth; published.go: its refusal
		if uses != want {
			t.Fatalf("%s names EmptyRoot %d times; want %d (derived in Reader.Open only)", f, uses, want)
		}
	}
}
