package layout

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

// THE EMPTY ROOT IS DERIVED FOR A NAMED VOLUME ONLY.
// A named volume is born on the canonical empty root, which no
// object backs: its reader opens it with ZERO fetches. An UNNAMED (legacy)
// volume whose first cut committed an empty root has a STORED object of that
// very name (NameRoot names it at session generation 0): its reader fetches
// it, and a missing or a corrupt one is an error, as before the named birth
// existed. A missing session-named root is an error for both readers.
func TestTheEmptyRootIsDerivedForANamedVolumeOnly(t *testing.T) {
	ctx := context.Background()
	stored := map[string][]byte{}
	var fetches atomic.Int32
	fetch := func(_ context.Context, p string) ([]byte, bool, error) {
		fetches.Add(1)
		b, ok := stored[p]
		return b, ok, nil
	}
	named, err := NewNamedReader("/blocks/"+NamedObjectsDir, idFor("v"), fetch)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := named.Open(ctx, EmptyRoot); err != nil || fetches.Load() != 0 {
		t.Fatalf("a named volume's birth root: %v after %d fetches; want opened with none", err, fetches.Load())
	}

	legacy, err := NewReader("/blocks", "v-00112233", fetch)
	if err != nil {
		t.Fatal(err)
	}
	name, raw, err := NameRoot(Root{})
	if err != nil || name != EmptyRoot {
		t.Fatalf("a stored empty root is named %s (%v); this test assumes the canonical name %s", name, err, EmptyRoot)
	}
	fetches.Store(0)
	if _, err := legacy.Open(ctx, EmptyRoot); err == nil || fetches.Load() != 1 {
		t.Fatalf("an unnamed volume's MISSING empty root: %v after %d fetches; want an error after 1", err, fetches.Load())
	}
	at := "/blocks/v-00112233/" + name.Path()
	stored[at] = append([]byte("x"), raw...)
	fetches.Store(0)
	if _, err := legacy.Open(ctx, EmptyRoot); !errors.Is(err, ErrCorrupt) || fetches.Load() != 1 {
		t.Fatalf("an unnamed volume's CORRUPT empty root: %v after %d fetches; want ErrCorrupt after 1", err, fetches.Load())
	}
	stored[at] = raw
	fetches.Store(0)
	if _, err := legacy.Open(ctx, EmptyRoot); err != nil || fetches.Load() != 1 {
		t.Fatalf("an unnamed volume's stored empty root: %v after %d fetches; want opened after 1", err, fetches.Load())
	}

	session := RootName{Hash: Sum([]byte("never written")), SessionGen: 3}
	for which, rd := range map[string]*Reader{"named": named, "unnamed": legacy} {
		fetches.Store(0)
		if _, err := rd.Open(ctx, session); err == nil || fetches.Load() != 1 {
			t.Fatalf("a missing session root through the %s reader: %v after %d fetches; want an error after 1", which, err, fetches.Load())
		}
	}
}
