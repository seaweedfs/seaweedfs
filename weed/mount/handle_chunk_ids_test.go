package mount

import (
	"bytes"
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// chunkIdsEntry is a file with a data chunk that names a source chunk and,
// with manifest, a manifest chunk, each with a valid id string. A handle that
// gets a manifest resolves it from the volume servers (none here), so only
// paths that do not resolve manifests get one.
func chunkIdsEntry(name string, inode uint64, manifest bool) *filer_pb.Entry {
	e := &filer_pb.Entry{
		Name: name,
		Attributes: &filer_pb.FuseAttributes{
			FileMode: 0o644, FileSize: 10, Inode: inode, Mtime: 5, Uid: 1000, Gid: 1000,
		},
		Chunks: []*filer_pb.FileChunk{
			{FileId: "3,0a00000001", SourceFileId: "4,0c00000003", Offset: 0, Size: 5},
		},
	}
	if manifest {
		e.Chunks = append(e.Chunks, &filer_pb.FileChunk{FileId: "3,0b00000002", Offset: 5, Size: 5, IsChunkManifest: true})
	} else {
		e.Attributes.FileSize = 5
	}
	return e
}

// compactEntry is a copy of e with its chunks in the form the filer stores,
// and so sends, them in: a file id object and no id string.
func compactEntry(e *filer_pb.Entry) *filer_pb.Entry {
	c := proto.Clone(e).(*filer_pb.Entry)
	filer_pb.BeforeEntrySerialization(c.Chunks)
	for _, chunk := range c.Chunks {
		if chunk.FileId != "" || chunk.Fid == nil {
			panic("test chunk ids must parse")
		}
	}
	return c
}

// cachedEntry is a copy of e as the meta cache hands it out: its chunks hold
// both the id string and the id object, like the chunks uploads make.
func cachedEntry(e *filer_pb.Entry) *filer_pb.Entry {
	c := compactEntry(e)
	filer_pb.AfterEntryDeserialization(c.Chunks)
	return c
}

func requireIdStrings(t *testing.T, where string, chunks []*filer_pb.FileChunk) {
	t.Helper()
	if len(chunks) == 0 {
		t.Fatalf("%s: no chunks", where)
	}
	for i, c := range chunks {
		if c.FileId == "" || c.SourceFid != nil && c.SourceFileId == "" {
			t.Fatalf("%s: chunk %d %v has no id string: its first GetFileIdString writes it while others read", where, i, c)
		}
	}
}

// The filer sends chunks without id strings. A handle gives them theirs
// before it shares them, on every way such chunks come in.
func TestHandleChunksFromTheFilerCarryTheirIdStrings(t *testing.T) {
	t.Run("acknowledged base", func(t *testing.T) {
		wfs := newHandoverWFS(t)
		sent := chunkIdsEntry("f", 7, true)
		resp := &filer_pb.CreateEntryResponse{MetadataEvent: &filer_pb.SubscribeMetadataResponse{
			EventNotification: &filer_pb.EventNotification{NewEntry: compactEntry(sent)},
		}}
		requireIdStrings(t, "acknowledged base", wfs.ackedBase(resp, sent).Chunks)
		if id := resp.MetadataEvent.EventNotification.NewEntry.Chunks[0].FileId; id != "" {
			t.Fatalf("ackedBase changed the response it read: %q", id)
		}
	})

	t.Run("open, refresh and rebase", func(t *testing.T) {
		wfs := newHandoverWFS(t)
		inode := wfs.inodeToPath.Lookup("/f", time.Now().Unix(), false, false, 0, true)
		fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, compactEntry(chunkIdsEntry("f", inode, false)), 111, 5)
		requireIdStrings(t, "opened handle", fh.GetEntry().GetEntry().Chunks)
		requireIdStrings(t, "opened handle's base", fh.baseEntry.Load().Chunks)

		fh.SetEntry(compactEntry(chunkIdsEntry("f", inode, false)))
		requireIdStrings(t, "refreshed handle", fh.GetEntry().GetEntry().Chunks)

		sent := proto.Clone(fh.GetEntry().GetEntry()).(*filer_pb.Entry)
		fh.rebaseEntry(compactEntry(chunkIdsEntry("f", inode, false)), sent)
		requireIdStrings(t, "rebased handle", fh.GetEntry().GetEntry().Chunks)
	})

	t.Run("hard link created from the handle's file", func(t *testing.T) {
		wfs := newHandoverWFS(t)
		inode := wfs.inodeToPath.Lookup("/f", time.Now().Unix(), false, false, 0, true)
		fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, chunkIdsEntry("f", inode, false), 111, 5)
		// The link's create acknowledgment carries the stored entry.
		stored := compactEntry(chunkIdsEntry("f", inode, false))
		stored.HardLinkId, stored.HardLinkCounter = []byte{1, 2, 3}, 2
		fh.adoptLinkChange(stored, 222, 5)
		if got := fh.baseEntry.Load(); len(got.GetHardLinkId()) == 0 {
			t.Fatal("the link change was not adopted")
		}
		requireIdStrings(t, "linked base", fh.baseEntry.Load().Chunks)
		requireIdStrings(t, "linked handle", fh.GetEntry().GetEntry().Chunks)
	})

	t.Run("takeover from a predecessor holding filer chunks", func(t *testing.T) {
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
	})
}

// A flush compacting a handle's chunks (CompactFileChunks, outside the entry
// lock) and an upload attaching to its ChunkGroup (under a section lock) both
// ask the chunks for their id strings. Neither may write them: chunks an event
// refresh installed must already hold them. -race also reports such writes.
func TestHandleChunkReadersFindTheirIdStrings(t *testing.T) {
	wfs := newHandoverWFS(t)
	inode := wfs.inodeToPath.Lookup("/f", time.Now().Unix(), false, false, 0, true)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, cachedEntry(chunkIdsEntry("f", inode, false)), 111, 5)
	fh.SetEntry(compactEntry(chunkIdsEntry("f", inode, false)))
	chunks := fh.GetEntry().GetEntry().Chunks
	idStrings := func() (ids []string) {
		for _, c := range chunks {
			ids = append(ids, c.FileId, c.SourceFileId)
		}
		return ids
	}
	before := idStrings()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if _, _, err := filer.CompactFileChunks(context.Background(), nil, chunks); err != nil {
			t.Errorf("compact: %v", err)
		}
	}()
	upload := &filer_pb.FileChunk{FileId: "5,0d00000004", Fid: &filer_pb.FileId{VolumeId: 5, FileKey: 13, Cookie: 4}, Offset: 2, Size: 1, ModifiedTsNs: 9}
	if err := fh.entryChunkGroup.AddChunk(upload); err != nil {
		t.Errorf("attach: %v", err)
	}
	wg.Wait()
	if after := idStrings(); !slices.Equal(before, after) {
		t.Fatalf("the readers wrote the chunks' id strings: %q, then %q", before, after)
	}
}

// An event re-delivering what a handle already holds carries its chunks as the
// filer sends them, without id strings, while a handle opened from the meta
// cache holds them with theirs. It must still read as already reflected (only
// the version moves), not as a change that installs the entry again.
func TestAlreadyReflectedEventWithCompactChunks(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	// /dir is not cached, so the handle compares the event's own entry.
	inode := wfs.inodeToPath.Lookup(util.FullPath("/dir/file"), time.Now().Unix(), false, false, 0, false)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, cachedEntry(chunkIdsEntry("file", 0, false)), 0, 0)
	live, base := fh.GetEntry().GetEntry(), fh.baseEntry.Load()

	ev := updateEventFor("file", 5, 1500)
	ev.EventNotification.NewEntry = compactEntry(chunkIdsEntry("file", 0, false))
	if err := wfs.metaCache.ApplyMetadataResponse(context.Background(), ev, meta_cache.SubscriberMetadataResponseApplyOptions); err != nil {
		t.Fatalf("apply event: %v", err)
	}
	wfs.metaCache.WaitForEntryInvalidations()

	if fh.GetEntry().GetEntry() != live || fh.baseEntry.Load() != base {
		t.Fatal("the re-delivered entry was installed again as a change")
	}
	if got := fh.entryVersionTsNs.Load(); got != 1500 {
		t.Fatalf("handle version = %d, want 1500", got)
	}
}

// storedForm is a copy of e as a filer stores it: chunks in compact form.
func storedForm(e *filer_pb.Entry) *filer_pb.Entry {
	c := proto.Clone(e).(*filer_pb.Entry)
	filer_pb.BeforeEntrySerialization(c.Chunks)
	return c
}

// sameStored reports whether a filer takes a and b for the same entry, as an
// IF_ENTRY_EQUAL condition does: chunks are compared in compact form, so a
// handle's entry, whose chunks hold their id strings, matches the stored one.
func sameStored(a, b *filer_pb.Entry) bool {
	if a == nil || b == nil {
		return a == b
	}
	return proto.Equal(storedForm(a), storedForm(b))
}
