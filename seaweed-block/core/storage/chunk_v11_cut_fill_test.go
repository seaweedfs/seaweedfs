package storage

import (
	"bytes"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// M1 on the v1.1 format (ChunkStateK3 FillInstall, MarkDurable; mutants
// hash_partial, page_before_mark): a cut of a partial chunk (one block
// written, the rest only in HEAD) also fills it. The HEAD bytes the cut
// fetched are installed beneath the local write, the absence is resolved,
// and the record's Fill makes the chunk U before the cut's Hash (never Hash
// on P), so the commit leaves it HP. Its page shows P, the state before the
// fill, until the store's batched mark. A second cut compares and uploads
// nothing more, and the chunk reads locally with its write and HEAD's bytes.
func TestV11ACutOfAPartialChunkFillsIt(t *testing.T) {
	s, path, l, f := v11LazyVolume(t)
	const idx = 3
	written := makeBlock(ctBlockSize, 0xD1)
	if _, err := s.Write(idx*ctChunkBlocks+1, written); err != nil {
		t.Fatal(err)
	}
	if k := shadowKind(l, idx); k != chunkkernel.Partial {
		t.Fatalf("setup: %s, want P", k)
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	l.stMu.Lock()
	absent := l.absent[idx]
	l.stMu.Unlock()
	l.shadow.mu.Lock()
	_, scratch := l.shadow.scratchP[idx]
	l.shadow.mu.Unlock()
	if absent || scratch {
		t.Fatalf("after the cut: absent %v, scratch %v; want the chunk filled", absent, scratch)
	}
	if k := shadowKind(l, idx); k != chunkkernel.HashPublished {
		t.Fatalf("after the cut: %s, want HP (Fill, then Hash and Commit)", k)
	}
	if n := shadowDefects(l); n != 0 {
		t.Fatalf("%d shell events refused", n)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	if k := pageState(t, path, l.numChunks, idx); k != chunkkernel.Partial {
		t.Fatalf("page before the mark: %s, want P (the state before the fill)", k)
	}
	if err := l.markFills(l.shadow); err != nil {
		t.Fatal(err)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	if k := pageState(t, path, l.numChunks, idx); k != chunkkernel.HashPublished {
		t.Fatalf("page after the mark: %s, want HP", k)
	}

	before := f.stats()
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	for i := uint32(0); i < ctChunkBlocks; i++ {
		got, err := s.Read(idx*ctChunkBlocks + i)
		if err != nil {
			t.Fatal(err)
		}
		want := makeBlock(ctBlockSize, byte(0x40+idx*ctChunkBlocks+i))
		if i == 1 {
			want = written
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("block %d of the filled chunk: wrong bytes", i)
		}
	}
	if after := f.stats(); after.puts != before.puts || after.gets != before.gets {
		t.Fatalf("second cut and reads: %d puts, %d gets; want none (the chunk is local and clean)", after.puts-before.puts, after.gets-before.gets)
	}
}

// The run-time Changed takes an absent chunk's coverage from the store's
// bits, never from the engine's view (ChunkStateK3 changed_engine_view: the
// engine's bitmap may say local what a crash would not keep). The engine is
// made to say every block local while the store's bits hold one written
// block: Recover's Changed must give P (some), not U.
func TestV11RunTimeChangedTakesTheStoreBits(t *testing.T) {
	s, _, l, _ := v11LazyVolume(t)
	const idx = 3
	if _, err := s.Write(idx*ctChunkBlocks+1, makeBlock(ctBlockSize, 0xD1)); err != nil {
		t.Fatal(err)
	}
	l.stMu.Lock()
	for i := uint64(0); i < ctChunkBlocks; i++ {
		l.localBlocks[idx*ctChunkBlocks+i] = true
	}
	l.stMu.Unlock()
	s.mu.Lock()
	l.noteAllMutated()
	s.mu.Unlock()
	if k := shadowKind(l, idx); k != chunkkernel.Partial {
		t.Fatalf("Changed over one store bit with the engine saying all: %s, want P", k)
	}
}

// A block landing in the extent of an absent chunk is not a Write with the
// engine bitmap's coverage on v1.1 (ChunkStateK3 write_engine_view): the
// write's own event already carried the store's bits. Every block of a
// chunk landing directly leaves it P; the BASE completion's Changed(all)
// is what makes it U (TestShadowBaseInstallCompletingChangesEveryChunk).
func TestV11ALandingIsNotAWriteFromTheEngineBitmap(t *testing.T) {
	_, _, l, _ := v11LazyVolume(t)
	const idx = 2
	for i := uint64(0); i < ctChunkBlocks; i++ {
		l.OnExtentWrite(idx*ctChunkBlocks+i, 0)
	}
	if k := shadowKind(l, idx); k != chunkkernel.Partial {
		t.Fatalf("every block landed directly: %s, want P", k)
	}
	if n := shadowDefects(l); n != 0 {
		t.Fatalf("%d shell events refused", n)
	}
}
