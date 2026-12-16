package filer

import (
	"context"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/stretchr/testify/require"
)

// A write the store refuses for a concurrent transaction keeps
// ErrTransactionConflict on its way out, so the transaction runs again.
func TestRefusedWritesKeepTheConflict(t *testing.T) {
	conflict := fmt.Errorf("%w: could not serialize access due to concurrent update", ErrTransactionConflict)
	ctx := context.Background()

	t.Run("parent promoted to a directory", func(t *testing.T) {
		store := newStubFilerStore()
		f := newTestFiler(t, store, NewFilerRemoteStorage())
		store.entries["/d"] = &Entry{FullPath: "/d", Attr: Attr{Mode: 0o644}}
		store.updateErr = conflict
		err := f.CreateEntry(ctx, &Entry{FullPath: "/d/f", Attr: Attr{Mode: 0o644}}, nil, false, false, nil, false, 255)
		require.ErrorIs(t, err, ErrTransactionConflict)
	})

	for _, write := range []struct {
		name string
		run  func(*FilerStoreWrapper, *Entry) error
	}{
		{"InsertEntry", func(w *FilerStoreWrapper, e *Entry) error { return w.InsertEntry(ctx, e) }},
		{"UpdateEntry", func(w *FilerStoreWrapper, e *Entry) error { return w.UpdateEntry(ctx, e) }},
		{"InsertEntryKnownAbsent", func(w *FilerStoreWrapper, e *Entry) error {
			e.FullPath = "/d/c"
			return w.InsertEntryKnownAbsent(ctx, e)
		}},
	} {
		t.Run("hard link record on "+write.name, func(t *testing.T) {
			store := newStubFilerStore()
			id := linkedFile(t, store, "/d/a", "/d/b")
			b := store.entries["/d/b"].ShallowClone()
			b.Chunks = []*filer_pb.FileChunk{{FileId: "4,0d04", Size: 4}}
			store.setKvPutErr(conflict)
			require.ErrorIs(t, write.run(NewFilerStoreWrapper(store), b), ErrTransactionConflict)
			require.Equal(t, int32(2), linkCount(t, store, id))
		})
	}
}
