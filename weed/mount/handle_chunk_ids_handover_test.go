//go:build !windows

package mount

import (
	"bytes"
	"testing"
	"time"
)

// A taken-over handle and base may hold chunks as a predecessor got them from
// the filer, without id strings; the successor gives them theirs.
func TestTakenOverHandleChunksCarryTheirIdStrings(t *testing.T) {
	src := newHandoverWFS(t)
	inode := src.inodeToPath.Lookup("/f", time.Now().Unix(), false, false, 0, true)
	fh, id, _, _ := src.fhMap.AcquireFileHandle(src, inode, chunkIdsEntry("f", inode, false), 111, 5)
	fh.RememberPath("/f")
	// What a predecessor may hold: chunks as the filer sent them, a
	// manifest among them (a taken-over handle resolves it later).
	fh.entry.SetEntry(compactEntry(chunkIdsEntry("f", inode, true)))
	fh.baseEntry.Store(compactEntry(chunkIdsEntry("f", inode, true)))

	dst := newHandoverWFS(t)
	if err := dst.ImportHandoverState(bytes.NewReader(exportToBytes(t, src))); err != nil {
		t.Fatalf("import: %v", err)
	}
	got := dst.GetHandle(id)
	if got == nil {
		t.Fatal("the handle was not taken over")
	}
	requireIdStrings(t, "taken-over handle", got.GetEntry().GetEntry().Chunks)
	requireIdStrings(t, "taken-over base", got.baseEntry.Load().Chunks)
}
