package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

func TestMaybeMergeChunksSkipsSparseFile(t *testing.T) {
	fs := &FilerServer{option: &FilerOption{MaxMB: 4}}
	var chunks []*filer_pb.FileChunk
	offset := int64(0)
	for i := 0; i < MergeChunkMinCount+1; i++ {
		if i == MergeChunkMinCount/2 {
			offset += 1 << 20
		}
		chunks = append(chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: uint64(i + 1), Cookie: 1}, Offset: offset, Size: 1024, ModifiedTsNs: int64(i + 1)})
		offset += 1024
	}

	merged, err := fs.maybeMergeChunks(context.Background(), &operation.StorageOption{}, chunks)
	if err != nil {
		t.Fatal(err)
	}
	if len(merged) != len(chunks) {
		t.Fatalf("merged a sparse file into %d chunks, want its %d chunks unchanged", len(merged), len(chunks))
	}
}

// A -maxMB that is no usable chunk size is replaced for uploads and merges alike:
// neither may store an entry without its data.
func TestUploadsAndMergesKeepTheirDataWithAnyMaxMB(t *testing.T) {
	for _, maxMB := range []int{-1, 0, 4, 2048} {
		t.Run(fmt.Sprint(maxMB), func(t *testing.T) {
			f := newRenameTestFiler(t, newRenameTestStore())
			fs, volume := newInlineAppendUploadServer(t, f, 0, maxMB)
			r := httptest.NewRequest(http.MethodPut, "/file.txt", strings.NewReader("content"))
			w := httptest.NewRecorder()
			fs.PostHandler(w, r, 7)
			entry, err := f.FindEntry(r.Context(), "/file.txt")
			if err != nil {
				t.Fatalf("%v: %s", err, w.Body.String())
			}
			if len(entry.GetChunks()) != 1 || entry.FileSize != 7 {
				t.Errorf("uploaded %d bytes in chunks %v", entry.FileSize, entry.GetChunks())
			}

			var chunks []*filer_pb.FileChunk
			for i := 0; i < MergeChunkMinCount; i++ {
				chunk := &filer_pb.FileChunk{FileId: fmt.Sprintf("1,%08x", i+1000), Offset: int64(i), Size: 1, ModifiedTsNs: int64(i + 1)}
				volume.data[chunk.FileId] = []byte{byte(i)}
				chunks = append(chunks, chunk)
			}
			merged, err := fs.maybeMergeChunks(context.Background(), &operation.StorageOption{}, chunks)
			if err != nil {
				t.Fatal(err)
			}
			if len(merged) != 1 || merged[0].Size != uint64(MergeChunkMinCount) {
				t.Errorf("merged into %v", merged)
			}
		})
	}
}

type mergeCommitStore struct {
	*renameTestStore
	beforeUpdate func()
	err          error
}

func (s *mergeCommitStore) UpdateEntry(ctx context.Context, entry *filer.Entry) error {
	s.beforeUpdate()
	if s.err != nil {
		return s.err
	}
	return s.renameTestStore.UpdateEntry(ctx, entry)
}

func TestMergedChunksAreReclaimedAfterMetadataCommit(t *testing.T) {
	for _, mode := range []string{"append", "offset"} {
		for _, failCommit := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/fail=%t", mode, failCommit), func(t *testing.T) {
				ctx := context.Background()
				store := newRenameTestStore()
				f := newRenameTestFiler(t, store)
				fs, volume := newInlineAppendUploadServer(t, f, 0, 4)
				entry := &filer.Entry{FullPath: "/merge.txt", Attr: filer.Attr{FileSize: uint64(MergeChunkMinCount - 1)}}
				for i := 0; i < MergeChunkMinCount; i++ {
					chunk := &filer_pb.FileChunk{FileId: fmt.Sprintf("1,%08x", i+1000), Offset: int64(i), Size: 1, ModifiedTsNs: int64(i + 1)}
					volume.data[chunk.FileId] = []byte{byte(i)}
					entry.Chunks = append(entry.Chunks, chunk)
				}
				incoming := entry.Chunks[len(entry.Chunks)-1]
				entry.Chunks = entry.Chunks[:len(entry.Chunks)-1]
				if err := store.InsertEntry(ctx, entry); err != nil {
					t.Fatal(err)
				}
				original := proto.Clone(entry.ToProtoEntry()).(*filer_pb.Entry)
				commitStore := &mergeCommitStore{renameTestStore: store, beforeUpdate: func() {
					f.FileIdDeletionQueue.Consume(func(ids []string) {
						t.Errorf("queued chunks before metadata commit: %v", ids)
					})
				}}
				if failCommit {
					commitStore.err = errors.New("injected metadata failure")
				}
				f.Store = filer.NewFilerStoreWrapper(commitStore)
				query, size := "?offset=255", int64(MergeChunkMinCount)
				if mode == "append" {
					query, size = "?op=append", 1
					incoming.Offset = 0
				}
				r := httptest.NewRequest(http.MethodPut, "/merge.txt"+query, nil)
				_, err, cleanup := fs.saveMetaData(ctx, r, "merge.txt", "", &operation.StorageOption{}, 4<<20, nil, []*filer_pb.FileChunk{incoming}, size, nil)
				if failCommit != (err != nil) {
					t.Fatalf("save error = %v, failCommit = %t", err, failCommit)
				}
				stored, err := store.FindEntry(ctx, util.FullPath("/merge.txt"))
				if err != nil {
					t.Fatal(err)
				}
				if failCommit {
					if !proto.Equal(original, stored.ToProtoEntry()) {
						t.Fatal("failed commit changed the stored entry")
					}
					if len(cleanup) != 2 {
						t.Fatalf("rollback has %d chunks, want incoming and merged uploads", len(cleanup))
					}
					f.DeleteUncommittedChunks(ctx, cleanup)
				} else if len(cleanup) != 0 || len(stored.Chunks) != 1 {
					t.Fatalf("successful merge: cleanup=%v stored=%v", cleanup, stored.Chunks)
				}
				queued := make(map[string]bool)
				f.FileIdDeletionQueue.Consume(func(ids []string) {
					for _, id := range ids {
						queued[id] = true
					}
				})
				for _, chunk := range entry.Chunks {
					if queued[chunk.FileId] == failCommit {
						t.Errorf("committed chunk %s deletion=%t, failed commit=%t", chunk.FileId, queued[chunk.FileId], failCommit)
					}
				}
				if !queued[incoming.FileId] {
					t.Error("superseded incoming upload was not reclaimed")
				}
			})
		}
	}
}

func TestAppendManifestRollbackRetainsCommittedData(t *testing.T) {
	ctx := context.Background()
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	fs, _ := newInlineAppendUploadServer(t, f, 0, 4)
	// The chunks of a file with a hole are not merged.
	entry := &filer.Entry{FullPath: "/manifest.txt", Attr: filer.Attr{FileSize: uint64(MergeChunkMinCount)}}
	for i := 0; i < MergeChunkMinCount-1; i++ {
		entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{
			FileId: fmt.Sprintf("1,%08x", i+1000), Offset: int64(i + 1), Size: 1,
		})
	}
	if err := store.InsertEntry(ctx, entry); err != nil {
		t.Fatal(err)
	}
	f.Store = filer.NewFilerStoreWrapper(&inlineAppendFailUpdateStore{renameTestStore: store, err: errors.New("injected metadata failure")})
	incoming := &filer_pb.FileChunk{FileId: "1,00001000", Size: 1}
	r := httptest.NewRequest(http.MethodPut, "/manifest.txt?op=append", nil)
	_, err, cleanup := fs.saveMetaData(ctx, r, "manifest.txt", "", &operation.StorageOption{}, 4<<20, nil, []*filer_pb.FileChunk{incoming}, 1, nil)
	if err == nil {
		t.Fatal("expected metadata failure")
	}
	if len(cleanup) != 1 || cleanup[0] != incoming {
		t.Fatalf("rollback should contain only the incoming data chunk: %v", cleanup)
	}
	var queued []string
	f.FileIdDeletionQueue.Consume(func(ids []string) { queued = append(queued, ids...) })
	if len(queued) != 1 || queued[0] == incoming.FileId {
		t.Fatalf("expected only the new manifest blob to be queued: %v", queued)
	}
	for _, chunk := range entry.Chunks {
		if queued[0] == chunk.FileId {
			t.Fatalf("committed chunk %s was queued", chunk.FileId)
		}
	}
}

type stalledFindStore struct {
	*renameTestStore
	release chan struct{}
	started atomic.Int32
}

func (s *stalledFindStore) FindEntry(ctx context.Context, path util.FullPath) (*filer.Entry, error) {
	s.started.Add(1)
	<-s.release
	return s.renameTestStore.FindEntry(ctx, path)
}

func TestUploadedChunksAreKeptWhenTheLookupStalls(t *testing.T) {
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	fs := &FilerServer{filer: f, option: &FilerOption{}}
	synctest.Test(t, func(t *testing.T) {
		stalled := &stalledFindStore{renameTestStore: store, release: make(chan struct{})}
		defer close(stalled.release)
		f.Store = filer.NewFilerStoreWrapper(stalled)
		if got := fs.uploadedChunksNotReferenced(context.Background(), "/stalled.txt", []*filer_pb.FileChunk{{FileId: "1,00001000"}}); len(got) != 0 {
			t.Fatalf("unverified chunks returned for deletion: %v", got)
		}
	})
}

func TestStalledLookupsAreCapped(t *testing.T) {
	store := newRenameTestStore()
	f := newRenameTestFiler(t, store)
	fs := &FilerServer{filer: f, option: &FilerOption{}}
	synctest.Test(t, func(t *testing.T) {
		saved := uploadVerifications
		uploadVerifications = make(chan struct{}, 2)
		stalled := &stalledFindStore{renameTestStore: store, release: make(chan struct{})}
		f.Store = filer.NewFilerStoreWrapper(stalled)
		for i := 0; i < 4; i++ {
			if got := fs.uploadedChunksNotReferenced(context.Background(), "/stalled.txt", []*filer_pb.FileChunk{{FileId: "1,00001000"}}); len(got) != 0 {
				t.Errorf("unverified chunks returned for deletion: %v", got)
			}
		}
		if got := stalled.started.Load(); got != 2 {
			t.Errorf("%d lookups reached the stalled store, want 2", got)
		}
		close(stalled.release)
		synctest.Wait()
		if got := fs.uploadedChunksNotReferenced(context.Background(), "/stalled.txt", []*filer_pb.FileChunk{{FileId: "1,00001000"}}); len(got) != 1 {
			t.Errorf("recovered store: %d chunks returned for deletion, want 1", len(got))
		}
		synctest.Wait()
		uploadVerifications = saved
	})
}
