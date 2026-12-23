package weed_server

import (
	"context"
	"slices"
	"sort"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A write that replaces one name of a hard-linked file unlinks that name and
// nothing else: the file's other names keep reading its chunks. These tests
// write over /dir/dst.txt, one of the links set up by hardLinkedTarget, whose
// file's only chunk is 3,0c03; with two links /dir/other.txt is the second.

const replacedChunk, writtenChunk = "3,0c03", "4,0d04"

func fileEntryWithChunk(path string, inode uint64, fileId string) *filer.Entry {
	return fileEntryWithChunkValue(path, inode, &filer_pb.FileChunk{FileId: fileId, Offset: 0, Size: 4, ModifiedTsNs: 1})
}

func fileEntryWithChunkValue(path string, inode uint64, chunk *filer_pb.FileChunk) *filer.Entry {
	entry := newFileEntry(path, inode)
	entry.Chunks = []*filer_pb.FileChunk{chunk}
	return entry
}

func queuedDeletions(f *filer.Filer) []string {
	var ids []string
	for i := 0; i < 2; i++ {
		f.FileIdDeletionQueue.Consume(func(batch []string) { ids = append(ids, batch...) })
	}
	sort.Strings(ids)
	return ids
}

// hardLinkedTargetWithChunkValue puts /dir/dst.txt in the store as one of
// links hard links to a file whose only chunk is chunk; with two links
// /dir/other.txt is the second.
func hardLinkedTargetWithChunkValue(t *testing.T, store *renameTestStore, links int32, chunk *filer_pb.FileChunk) filer.HardLinkId {
	t.Helper()
	id := filer.HardLinkId("hl-chunks-test-01")
	shared := fileEntryWithChunkValue("/dir/dst.txt", 303, chunk)
	shared.HardLinkId, shared.HardLinkCounter = id, links
	blob, err := shared.EncodeAttributesAndChunks()
	if err != nil {
		t.Fatalf("encode hard link: %v", err)
	}
	store.kv = map[string][]byte{string(id): blob}
	for _, p := range []string{"/dir/dst.txt", "/dir/other.txt"}[:min(int(links), 2)] {
		link := newFileEntry(p, 303)
		link.HardLinkId, link.HardLinkCounter = id, links
		store.entries[p] = link
	}
	return id
}

func hardLinkedTarget(t *testing.T, store *renameTestStore, links int32) filer.HardLinkId {
	return hardLinkedTargetWithChunkValue(t, store, links, &filer_pb.FileChunk{FileId: replacedChunk, Offset: 0, Size: 4, ModifiedTsNs: 1})
}

func hardLinkChunkServer(t *testing.T, links int32) (*FilerServer, *filer.Filer, *renameTestStore, filer.HardLinkId) {
	t.Helper()
	store := newRenameTestStore()
	store.entries["/dir"] = newDirectoryEntry("/dir", 100)
	id := hardLinkedTarget(t, store, links)
	swapNotificationQueue(t, &captureQueue{})
	f := newRenameTestFiler(t, store)
	return &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}, f, store, id
}

func written(fileId string, tsNs int64) *filer_pb.FileChunk {
	return &filer_pb.FileChunk{FileId: fileId, Offset: 0, Size: 4, ModifiedTsNs: tsNs}
}

func dstEntry(hardLinkId filer.HardLinkId, links int32, chunks ...*filer_pb.FileChunk) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:            "dst.txt",
		Attributes:      &filer_pb.FuseAttributes{Mtime: 1700000100, FileMode: 0644, Inode: 404, FileSize: 4},
		Chunks:          chunks,
		HardLinkId:      hardLinkId,
		HardLinkCounter: links,
	}
}

// checkDeletions compares the distinct chunks queued for deletion: a chunk
// both the old entry's diff and the request's covered chunks name is queued
// twice, which deletes it once.
func checkDeletions(t *testing.T, f *filer.Filer, want ...string) {
	t.Helper()
	got := slices.Compact(queuedDeletions(f))
	if len(got) != len(want) {
		t.Fatalf("queued chunk deletions = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("queued chunk deletions = %v, want %v", got, want)
		}
	}
}

// checkOtherLink checks that /dir/other.txt, the surviving link, reads
// wantChunk with wantLinks links.
func checkOtherLink(t *testing.T, f *filer.Filer, wantChunk string, wantLinks int32) {
	t.Helper()
	other, err := f.FindEntry(context.Background(), "/dir/other.txt")
	if err != nil {
		t.Fatalf("find the other link: %v", err)
	}
	if other.HardLinkCounter != wantLinks {
		t.Fatalf("other link count = %d, want %d", other.HardLinkCounter, wantLinks)
	}
	if chunks := other.GetChunks(); len(chunks) != 1 || chunks[0].GetFileIdString() != wantChunk {
		t.Fatalf("other link chunks = %v, want %s", chunks, wantChunk)
	}
}

func createDst(t *testing.T, server *FilerServer, entry *filer_pb.Entry) {
	t.Helper()
	resp, err := server.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
		Directory: "/dir", Entry: entry, SkipCheckParentDirectory: true,
	})
	if err != nil || resp.Error != "" {
		t.Fatalf("CreateEntry: %v %q", err, resp.GetError())
	}
}

func updateDst(t *testing.T, server *FilerServer, entry *filer_pb.Entry) {
	t.Helper()
	if _, err := server.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: "/dir", Entry: entry}); err != nil {
		t.Fatalf("UpdateEntry: %v", err)
	}
}

// A create over the path (an S3 PUT, a client that does not know the path is
// a hard link) replaces dst.txt with a new file.
func TestCreateEntryOverHardLinkKeepsSharedChunks(t *testing.T) {
	server, f, store, id := hardLinkChunkServer(t, 2)
	createDst(t, server, dstEntry(nil, 0, written(writtenChunk, 2)))

	checkDeletions(t, f)
	checkOtherLink(t, f, replacedChunk, 1)
	if _, found := store.kv[string(id)]; !found {
		t.Fatal("hard link record deleted while a link remains")
	}
	dst, err := f.FindEntry(context.Background(), "/dir/dst.txt")
	if err != nil {
		t.Fatalf("find dst: %v", err)
	}
	if len(dst.HardLinkId) != 0 || len(dst.GetChunks()) != 1 || dst.GetChunks()[0].GetFileIdString() != writtenChunk {
		t.Fatalf("dst = link %x chunks %v, want a plain file with %s", dst.HardLinkId, dst.GetChunks(), writtenChunk)
	}
}

func TestCreateEntryOverLastHardLinkDeletesItsChunks(t *testing.T) {
	server, f, store, id := hardLinkChunkServer(t, 1)
	createDst(t, server, dstEntry(nil, 0, written(writtenChunk, 2)))

	checkDeletions(t, f, replacedChunk)
	if _, found := store.kv[string(id)]; found {
		t.Fatal("hard link record kept after its last link was replaced")
	}
}

// A create whose chunk list still carries the file's chunk under a newer one
// (a client writing over the range from a stale view): the covered chunk is
// the other link's data.
func TestCreateEntryOverHardLinkKeepsSharedChunkItCovers(t *testing.T) {
	server, f, _, _ := hardLinkChunkServer(t, 2)
	createDst(t, server, dstEntry(nil, 0, written(replacedChunk, 1), written(writtenChunk, 2)))

	checkDeletions(t, f)
	checkOtherLink(t, f, replacedChunk, 1)
}

// The lookup of dst.txt fails to read the shared record: the create is refused
// with nothing changed, and goes through once the record can be read.
func TestCreateEntryOverHardLinkKeepsSharedChunkItCoversAfterFailedLookup(t *testing.T) {
	server, f, store, _ := hardLinkChunkServer(t, 2)
	store.kvGetErrs = 1
	resp, err := server.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
		Directory: "/dir", SkipCheckParentDirectory: true,
		Entry: dstEntry(nil, 0, written(replacedChunk, 1), written(writtenChunk, 2)),
	})
	if err == nil && resp.Error == "" {
		t.Fatal("CreateEntry replaced a name whose hard link record was not read")
	}
	checkDeletions(t, f)
	checkOtherLink(t, f, replacedChunk, 2)

	createDst(t, server, dstEntry(nil, 0, written(replacedChunk, 1), written(writtenChunk, 2)))
	checkDeletions(t, f)
	checkOtherLink(t, f, replacedChunk, 1)
}

func TestCreateEntryOverLastHardLinkDeletesChunkItCovers(t *testing.T) {
	server, f, _, _ := hardLinkChunkServer(t, 1)
	createDst(t, server, dstEntry(nil, 0, written(replacedChunk, 1), written(writtenChunk, 2)))

	checkDeletions(t, f, replacedChunk)
}

// An update that no longer carries the hard link (a client with a stale view
// of dst.txt) drops this name's link like a create over it.
func TestUpdateEntryDroppingHardLinkKeepsSharedChunks(t *testing.T) {
	server, f, store, id := hardLinkChunkServer(t, 2)
	updateDst(t, server, dstEntry(nil, 0, written(writtenChunk, 2)))

	checkDeletions(t, f)
	checkOtherLink(t, f, replacedChunk, 1)
	if _, found := store.kv[string(id)]; !found {
		t.Fatal("hard link record deleted while a link remains")
	}
}

func TestUpdateEntryDroppingLastHardLinkDeletesItsChunks(t *testing.T) {
	server, f, _, _ := hardLinkChunkServer(t, 1)
	updateDst(t, server, dstEntry(nil, 0, written(writtenChunk, 2)))

	checkDeletions(t, f, replacedChunk)
}

// Writing the file through one of its names changes the file for every name,
// so the chunk the write replaced is garbage.
func TestUpdateEntryThroughHardLinkDeletesReplacedChunk(t *testing.T) {
	server, f, _, id := hardLinkChunkServer(t, 2)
	updateDst(t, server, dstEntry(id, 2, written(writtenChunk, 2)))

	checkDeletions(t, f, replacedChunk)
	checkOtherLink(t, f, writtenChunk, 2)
}

func TestUpdateEntryThroughHardLinkKeepsEquivalentChunkSpellings(t *testing.T) {
	for _, tc := range []struct {
		name      string
		stored    *filer_pb.FileChunk
		requested *filer_pb.FileChunk
	}{
		{
			name:      "suffix to structured",
			stored:    &filer_pb.FileChunk{FileId: "3,0c00000003_1", Offset: 0, Size: 4, ModifiedTsNs: 1},
			requested: &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: 13, Cookie: 3}, Offset: 0, Size: 4, ModifiedTsNs: 2},
		},
		{
			name:      "structured to suffix",
			stored:    &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: 13, Cookie: 3}, Offset: 0, Size: 4, ModifiedTsNs: 1},
			requested: &filer_pb.FileChunk{FileId: "3,0c00000003_1", Offset: 0, Size: 4, ModifiedTsNs: 2},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newRenameTestStore()
			store.entries["/dir"] = newDirectoryEntry("/dir", 100)
			id := hardLinkedTargetWithChunkValue(t, store, 2, tc.stored)
			swapNotificationQueue(t, &captureQueue{})
			f := newRenameTestFiler(t, store)
			server := &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}

			updateDst(t, server, dstEntry(id, 2, tc.requested))

			checkDeletions(t, f)
			checkOtherLink(t, f, tc.requested.GetFileIdString(), 2)
		})
	}
}

func TestUpdateEntryDoesNotDeleteCoveredEquivalentChunkSpellings(t *testing.T) {
	for _, tc := range []struct {
		name       string
		stored     *filer_pb.FileChunk
		older      *filer_pb.FileChunk
		newer      *filer_pb.FileChunk
		wantDelete string
	}{
		{
			name:   "suffix to structured",
			stored: &filer_pb.FileChunk{FileId: "3,0c00000003_1", Offset: 0, Size: 4, ModifiedTsNs: 1},
			older:  &filer_pb.FileChunk{FileId: "3,0c00000003_1", Offset: 0, Size: 4, ModifiedTsNs: 1},
			newer:  &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: 13, Cookie: 3}, Offset: 0, Size: 4, ModifiedTsNs: 2},
		},
		{
			name:   "structured to suffix",
			stored: &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: 13, Cookie: 3}, Offset: 0, Size: 4, ModifiedTsNs: 1},
			older:  &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: 13, Cookie: 3}, Offset: 0, Size: 4, ModifiedTsNs: 1},
			newer:  &filer_pb.FileChunk{FileId: "3,0c00000003_1", Offset: 0, Size: 4, ModifiedTsNs: 2},
		},
		{
			name:       "different needle remains garbage",
			stored:     &filer_pb.FileChunk{FileId: "3,0c00000003_1", Offset: 0, Size: 4, ModifiedTsNs: 1},
			older:      &filer_pb.FileChunk{FileId: "3,0c00000003_1", Offset: 0, Size: 4, ModifiedTsNs: 1},
			newer:      &filer_pb.FileChunk{FileId: "3,0c00000004_1", Offset: 0, Size: 4, ModifiedTsNs: 2},
			wantDelete: "3,0c00000003_1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, f, store, id := hardLinkChunkServer(t, 1)
			// hardLinkChunkServer already installed the shared record; replace its
			// chunk with the spelling under test while retaining the same link ID.
			shared := fileEntryWithChunkValue("/dir/dst.txt", 303, tc.stored)
			shared.HardLinkId, shared.HardLinkCounter = id, 1
			blob, err := shared.EncodeAttributesAndChunks()
			if err != nil {
				t.Fatalf("encode shared chunk: %v", err)
			}
			store.kv = map[string][]byte{}
			store.kv[string(id)] = blob

			updateDst(t, server, dstEntry(id, 1, tc.older, tc.newer))
			if tc.wantDelete == "" {
				checkDeletions(t, f)
			} else {
				checkDeletions(t, f, tc.wantDelete)
			}
			stored, err := f.FindEntry(context.Background(), "/dir/dst.txt")
			if err != nil {
				t.Fatalf("find updated entry: %v", err)
			}
			if len(stored.GetChunks()) != 1 {
				t.Fatalf("updated chunks = %v, want only the visible chunk", stored.GetChunks())
			}
			got := stored.GetChunks()[0]
			if got.GetFileIdString() != tc.newer.GetFileIdString() || got.Offset != tc.newer.Offset || got.Size != tc.newer.Size || got.ModifiedTsNs != tc.newer.ModifiedTsNs {
				t.Fatalf("updated chunk = %v, want visible chunk %v", got, tc.newer)
			}
		})
	}
}

func renameSrcOverHardLinkedDst(t *testing.T, server *FilerServer, store *renameTestStore) {
	t.Helper()
	store.entries["/dir/src.txt"] = fileEntryWithChunk("/dir/src.txt", 101, "1,0a01")
	if _, err := server.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: "/dir", OldName: "src.txt", NewDirectory: "/dir", NewName: "dst.txt",
	}); err != nil {
		t.Fatalf("AtomicRenameEntry: %v", err)
	}
	dst, err := server.filer.FindEntry(context.Background(), "/dir/dst.txt")
	if err != nil {
		t.Fatalf("find dst: %v", err)
	}
	if chunks := dst.GetChunks(); len(chunks) != 1 || chunks[0].GetFileIdString() != "1,0a01" {
		t.Fatalf("dst chunks = %v, want the renamed file's 1,0a01", chunks)
	}
}

// Saving a file by writing a temporary one and renaming it over the old
// name (Python's .pyc writes, checkpoint savers) must not take the data of
// another hard link to the old file with it.
func TestAtomicRenameEntryOverHardLinkKeepsSharedChunks(t *testing.T) {
	server, f, store, id := hardLinkChunkServer(t, 2)
	renameSrcOverHardLinkedDst(t, server, store)

	checkDeletions(t, f)
	checkOtherLink(t, f, replacedChunk, 1)
	if _, found := store.kv[string(id)]; !found {
		t.Fatal("hard link record deleted while a link remains")
	}
}

// The store stops reading hard link records once the new name is stored. The
// rename still takes the old name away: left behind, it would be a name the
// file's record does not count, and the file would be deleted under it.
func TestAtomicRenameEntryOfAHardLinkFinishesWithoutItsRecord(t *testing.T) {
	server, f, store, _ := hardLinkChunkServer(t, 2)
	store.afterOp = func(op string, p util.FullPath) {
		if p == "/dir/moved.txt" {
			store.kvGetErrs = 100
		}
	}
	if _, err := server.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: "/dir", OldName: "dst.txt", NewDirectory: "/dir", NewName: "moved.txt",
	}); err != nil {
		t.Fatalf("AtomicRenameEntry: %v", err)
	}
	if store.kvGetErrs == 100 {
		t.Fatal("the rename read no record after it stored the new name")
	}
	store.kvGetErrs = 0

	if _, err := f.FindEntry(context.Background(), "/dir/dst.txt"); err != filer_pb.ErrNotFound {
		t.Fatalf("old name after the rename: %v, want %v", err, filer_pb.ErrNotFound)
	}
	moved, err := f.FindEntry(context.Background(), "/dir/moved.txt")
	if err != nil {
		t.Fatalf("find the new name: %v", err)
	}
	if chunks := moved.GetChunks(); len(chunks) != 1 || chunks[0].GetFileIdString() != replacedChunk {
		t.Fatalf("new name chunks = %v, want %s", chunks, replacedChunk)
	}
	checkDeletions(t, f)
	checkOtherLink(t, f, replacedChunk, 2)
}

func TestAtomicRenameEntryOverLastHardLinkDeletesItsChunks(t *testing.T) {
	server, f, store, id := hardLinkChunkServer(t, 1)
	renameSrcOverHardLinkedDst(t, server, store)

	checkDeletions(t, f, replacedChunk)
	if _, found := store.kv[string(id)]; found {
		t.Fatal("hard link record kept after its last link was replaced")
	}
}

// Two clients link a file at the same moment, each from an entry that had no
// link yet, so each gives the name a link id of its own. The file has the
// first one's when the second arrives. Taken, the second would move the name
// to its id and leave the first client's new name alone on the other: one
// file's chunks under two link ids, each deleting them under the other with
// its last name. The update is refused, nothing changes, and the client links
// under the id the file has.
func TestUpdateEntryRefusesAFileASecondLinkId(t *testing.T) {
	server, f, store, id := hardLinkChunkServer(t, 2)
	second := filer.HardLinkId("hl-chunks-test-02")

	_, err := server.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{
		Directory: "/dir", Entry: dstEntry(second, 2, written(replacedChunk, 1)),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("update with a second link id: %v, want FailedPrecondition", err)
	}
	checkDeletions(t, f)
	checkOtherLink(t, f, replacedChunk, 2)
	dst, err := f.FindEntry(context.Background(), "/dir/dst.txt")
	if err != nil {
		t.Fatalf("find dst: %v", err)
	}
	if string(dst.HardLinkId) != string(id) {
		t.Fatalf("dst has link id %q, want the file's %q", dst.HardLinkId, id)
	}
	if _, found := store.kv[string(second)]; found {
		t.Fatal("the refused link id got a record")
	}

	updateDst(t, server, dstEntry(id, 3, written(replacedChunk, 1)))
	checkDeletions(t, f)
}

// filer.sync sends the other cluster's link id without its record: taken.
func TestUpdateEntryFromOtherClusterTakesItsLinkId(t *testing.T) {
	server, f, _, _ := hardLinkChunkServer(t, 2)
	other := filer.HardLinkId("hl-chunks-test-02")

	if _, err := server.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{
		Directory: "/dir", Entry: dstEntry(other, 2, written(replacedChunk, 1)), IsFromOtherCluster: true,
	}); err != nil {
		t.Fatalf("replicated update with another link id: %v", err)
	}
	dst, err := f.FindEntry(context.Background(), "/dir/dst.txt")
	if err != nil {
		t.Fatalf("find dst: %v", err)
	}
	if string(dst.HardLinkId) != string(other) {
		t.Fatalf("dst has link id %q, want the replicated %q", dst.HardLinkId, other)
	}
}

// A link id that has a record is another file's, not a second one for this
// file: an update that carries it puts that file at the name, which leaves
// the old file as a create over the name does.
func TestUpdateEntryWithAnotherFilesLinkIdReplacesTheName(t *testing.T) {
	server, f, store, id := hardLinkChunkServer(t, 2)
	another := filer.HardLinkId("hl-chunks-test-03")
	shared := fileEntryWithChunk("/dir/third.txt", 505, writtenChunk)
	shared.HardLinkId, shared.HardLinkCounter = another, 1
	blob, err := shared.EncodeAttributesAndChunks()
	if err != nil {
		t.Fatalf("encode hard link: %v", err)
	}
	store.kv[string(another)] = blob
	store.entries["/dir/third.txt"] = shared

	updateDst(t, server, dstEntry(another, 2, written(writtenChunk, 2)))

	checkDeletions(t, f)
	checkOtherLink(t, f, replacedChunk, 1)
	if _, found := store.kv[string(id)]; !found {
		t.Fatal("hard link record deleted while a link remains")
	}
}
