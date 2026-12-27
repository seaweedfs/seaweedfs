//go:build !freebsd

package mount

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// rewriteChunks has the open file hold one chunk of size bytes in place of all it
// had, as a flush does with a file of too many overlapping chunks.
func rewriteChunks(fh *FileHandle, key, size uint64) {
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: key, Cookie: 1}, Size: size, ModifiedTsNs: int64(key)}}
	})
	fh.noteRewrite()
	fh.dirtyMetadata.Store(true)
}

func appendChunk(fh *FileHandle, key uint64, size uint64) {
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: key, Cookie: 1}, Offset: int64(e.Attributes.FileSize), Size: size, ModifiedTsNs: int64(key)})
		e.Attributes.FileSize += size
	})
	fh.dirtyMetadata.Store(true)
}

// A flush that has rewritten the chunks of a file is stored, and its answer lost.
// The filer refuses the next send over the entry it has now, which is no change of
// another client: the flush succeeds, and so do the later ones.
func TestFlushOfRewrittenChunksWhoseAnswerWasLost(t *testing.T) {
	const allSends = 1 << 20
	for _, c := range []struct {
		name  string
		lost  int32 // of the answers to the flush
		since func(fh *FileHandle)
		want  []uint64
	}{
		{"sent again", 1, nil, []uint64{50}},
		{"and to the last send, flushed again", allSends, func(fh *FileHandle) { fh.dirtyMetadata.Store(true) }, []uint64{50}},
		{"and to the last send, written since", allSends, func(fh *FileHandle) { appendChunk(fh, 60, 100) }, []uint64{50, 60}},
		{"and to the last send, written and rewritten since", allSends, func(fh *FileHandle) {
			appendChunk(fh, 60, 100)
			rewriteChunks(fh, 70, 300)
		}, []uint64{70}},
	} {
		t.Run(c.name, func(t *testing.T) {
			fake := newLostCreateFiler(nil)
			wfs, fh := newLostCreate(t, fake, []*filer_pb.FileChunk{lostCreateChunk(1), lostCreateChunk(2)}, nil)
			if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
				t.Fatalf("first flush: %v", code)
			}
			rewriteChunks(fh, 50, 200)
			fake.lose.Store(c.lost)
			code := wfs.doFlush(context.Background(), fh, 0, 0, false, metadataFlushTimeout/20)
			fake.lose.Store(0)
			if lostAll := c.lost == allSends; lostAll != (code != fuse.OK) {
				t.Fatalf("the flush whose answers were lost: %v", code)
			}
			wantChunks(t, "the filer", fake.stored(), 50)
			if c.since == nil {
				return
			}
			c.since(fh)
			if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
				t.Fatalf("the next flush: %v", code)
			}
			stored := fake.stored()
			if len(c.want) == 1 {
				// A chunk that a newer one hides may stay.
				stored.Chunks = stored.Chunks[len(stored.Chunks)-1:]
			}
			wantChunks(t, "the filer", stored, c.want...)
			if size := stored.Attributes.FileSize; size != fh.GetEntry().GetEntry().Attributes.FileSize {
				t.Errorf("the stored size is %d, the open file's %d", size, fh.GetEntry().GetEntry().Attributes.FileSize)
			}
		})
	}
}

// The filer refuses a resend over the rewrite a lost answer stored, and then
// stalls. The refusal was over the handle's own entry: its writeback content
// stays pending for a later flush.
func TestFlushOfRewriteWhoseMergedResendStalls(t *testing.T) {
	fake := newLostCreateFiler(nil)
	wfs, fh := newLostCreate(t, fake, []*filer_pb.FileChunk{lostCreateChunk(1), lostCreateChunk(2)}, nil)
	if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
		t.Fatalf("first flush: %v", code)
	}
	rewriteChunks(fh, 50, 200)
	wfs.option.WritebackCache = true
	fh.writebackContentError = new(atomic.Bool)
	fh.dirtyContent = true
	var lost atomic.Bool
	fake.afterLost = func(*lostCreateFiler) { lost.Store(true) }
	fake.afterLookup = func(s *lostCreateFiler) {
		if lost.Load() {
			s.stalled.Store(true)
		}
	}
	fake.lose.Store(1)
	if code := wfs.doFlush(context.Background(), fh, 0, 0, false, metadataFlushTimeout/20); code == fuse.OK {
		t.Fatal("the flush succeeded with the filer stalled")
	}
	if !lost.Load() {
		t.Fatal("the rewrite was not stored")
	}
	wantChunks(t, "the filer", fake.stored(), 50)
	if fh.writebackContentError.Load() {
		t.Error("the writeback content was abandoned after a refusal over the handle's own rewrite")
	}
}

// The chunks are rewritten again after such a flush, and the next one fails too,
// before or after the filer has stored it. Whichever of the two rewrites the filer
// has is known to the flush after them.
func TestFlushAfterTwoRewritesThatFailed(t *testing.T) {
	for _, c := range []struct {
		name   string
		stored []bool // whether the filer stores each of the two
		want   uint64
	}{
		{"the first is stored", []bool{true, false}, 50},
		{"the second is stored", []bool{false, true}, 70},
	} {
		t.Run(c.name, func(t *testing.T) {
			fake := newLostCreateFiler(nil)
			wfs, fh := newLostCreate(t, fake, []*filer_pb.FileChunk{lostCreateChunk(1), lostCreateChunk(2)}, nil)
			if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
				t.Fatalf("first flush: %v", code)
			}
			fake.lose.Store(1 << 20)
			for i, key := range []uint64{50, 70} {
				rewriteChunks(fh, key, 200)
				fake.stalled.Store(!c.stored[i])
				if code := wfs.doFlush(context.Background(), fh, 0, 0, false, metadataFlushTimeout/20); code == fuse.OK {
					t.Fatalf("flush %d succeeded without an answer", i)
				}
			}
			fake.stalled.Store(false)
			fake.lose.Store(0)
			wantChunks(t, "the filer", fake.stored(), c.want)
			appendChunk(fh, 80, 100)
			if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
				t.Fatalf("the next flush: %v", code)
			}
			if n := len(fake.stored().Chunks); n < 2 || fake.stored().Chunks[n-1].Fid.FileKey != 80 || fake.stored().Chunks[n-2].Fid.FileKey != 70 {
				t.Errorf("the filer has %v, want the second rewrite and what was appended", fake.stored().Chunks)
			}
		})
	}
}

// Control: a change that another client made does stand in the way of rewritten
// chunks, which were made without it, whether or not an answer was lost.
func TestFlushOfRewrittenChunksOverAnotherClientsChange(t *testing.T) {
	peerWrote := func(e *filer_pb.Entry) {
		e.Chunks = append(e.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 9, FileKey: 90, Cookie: 1}, Offset: 50, Size: 100, ModifiedTsNs: 90})
	}
	// A peer's setattr changes the ctime, and a resize the mtime too.
	peerSetattr := func(e *filer_pb.Entry, resized bool) {
		if resized {
			e.Attributes.Mtime++
		}
		e.Attributes.Ctime = e.Attributes.Mtime + 1
	}
	for _, c := range []struct {
		name   string
		stored bool // the rewritten chunks were, with the answers lost
		// appended: a flush of the rewrite failed unstored, and a chunk was
		// appended before the flush that was stored
		appended bool
		change   func(e *filer_pb.Entry)
	}{
		{"written before", false, false, peerWrote},
		{"written after the rewrite was stored", true, false, peerWrote},
		{"cut after the rewrite was stored", true, false, func(e *filer_pb.Entry) { e.Chunks[0].Size, e.Attributes.FileSize = 120, 120 }},
		{"chmod after the rewrite was stored", true, false, func(e *filer_pb.Entry) {
			e.Attributes.FileMode ^= 0o004
			peerSetattr(e, false)
		}},
		{"extended after the rewrite was stored", true, false, func(e *filer_pb.Entry) {
			e.Attributes.FileSize += 4096
			peerSetattr(e, true)
		}},
		{"what was appended to the rewrite cut after it was stored", true, true, func(e *filer_pb.Entry) {
			e.Chunks, e.Attributes.FileSize = e.Chunks[:len(e.Chunks)-1], 200
			peerSetattr(e, true)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			fake := newLostCreateFiler(nil)
			wfs, fh := newLostCreate(t, fake, []*filer_pb.FileChunk{lostCreateChunk(1), lostCreateChunk(2)}, nil)
			if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.OK {
				t.Fatalf("first flush: %v", code)
			}
			rewriteChunks(fh, 50, 200)
			if c.appended {
				fake.lose.Store(1 << 20)
				fake.stalled.Store(true)
				if code := wfs.doFlush(context.Background(), fh, 0, 0, false, metadataFlushTimeout/20); code == fuse.OK {
					t.Fatal("the stalled flush succeeded")
				}
				fake.stalled.Store(false)
				fake.lose.Store(0)
				appendChunk(fh, 60, 100)
			}
			if c.stored {
				fake.lose.Store(1 << 20)
				if code := wfs.doFlush(context.Background(), fh, 0, 0, false, metadataFlushTimeout/20); code == fuse.OK {
					t.Fatal("the flush succeeded without an answer")
				}
				fake.lose.Store(0)
			}
			changed := fake.stored()
			c.change(changed)
			changed.CommitTsNs++
			fake.put(changed)
			if code := wfs.doFlush(context.Background(), fh, 0, 0, false, 0); code != fuse.EIO {
				t.Errorf("flush over the other client's change: %v, want EIO", code)
			}
			if !proto.Equal(fake.stored(), changed) {
				t.Errorf("the filer has %v, want the other client's entry %v", fake.stored(), changed)
			}
		})
	}
}
