package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"path"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// Block 1.2: a command that arrives from OUTSIDE the data
// path (a holder's control entry) writes the record of a held volume only
// through the binding this process holds NOW. HolderStore looks the binding
// up once: none is a refusal (before the opening; after the binding is
// forgotten), and a store it returned keeps writing through THAT binding, so
// a command still in flight when the binding is released sends nothing.
//
// The control at the end shows why the entry must not use the plain store:
// after the release the plain store's lookup finds no binding and it writes.
func TestHolderStoreWritesOnlyThroughTheBindingItFound(t *testing.T) {
	ctx := context.Background()
	f := newFakeFiler()
	cat, err := NewBCatalog(f, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	geo := layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}
	v := createNamed(t, ctx, cat, "v", geo)
	record := func() []byte {
		t.Helper()
		e, err := f.LookupEntry(ctx, path.Join("/blocks", layout.NamedRecordDir), "v")
		if err != nil {
			t.Fatal(err)
		}
		return append([]byte(nil), e.Content...)
	}

	// 1. Before the opening this process holds no binding.
	if _, err := cat.HolderStore(v); !errors.Is(err, ErrNotHolder) {
		t.Fatalf("a holder's store with no binding: %v; want ErrNotHolder", err)
	}

	raw, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	h := claimNamedAt(t, ctx, raw, geo)
	me := layout.HolderID{Epoch: h.Epoch, Holder: "a", ClaimID: "k-a"}
	unbind := cat.BindVolume(v, h)

	// 2. Bound: a write through the holder's store is accepted.
	held, err := cat.HolderStore(v)
	if err != nil {
		t.Fatalf("a holder's store while bound: %v", err)
	}
	begun, err := layout.RunBegin(ctx, held, me, "") // a named record names its own session
	if err != nil {
		t.Fatalf("a write through the holder's store while bound: %v", err)
	}
	session := begun.Activity.Session

	// 3. The binding is released while a command still holds its store.
	unbind()
	before := record()
	if _, err := layout.RunAbort(ctx, held, me, session, layout.CauseSessionRollback); err == nil {
		t.Fatal("a store the holder's lookup returned wrote the record AFTER its binding was released")
	}
	if !bytes.Equal(record(), before) {
		t.Fatal("the record changed after the binding was released")
	}
	if _, err := cat.HolderStore(v); !errors.Is(err, ErrNotHolder) {
		t.Fatalf("a holder's store after the binding is forgotten: %v; want ErrNotHolder", err)
	}

	// Control: the plain store, after the release, writes unbound.
	plain, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := layout.RunAbort(ctx, plain, me, session, layout.CauseSessionRollback); err != nil {
		t.Fatalf("control: the plain store's write after the release: %v; want it accepted (this is the hole the holder's store closes)", err)
	}
	if bytes.Equal(record(), before) {
		t.Fatal("control: the plain store's write did not change the record")
	}
}
