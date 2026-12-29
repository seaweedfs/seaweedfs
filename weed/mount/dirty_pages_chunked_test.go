package mount

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/page_writer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Once a chunk upload fails its data is gone, so the handle must reject
// further writes instead of buffering the rest of the file — against a full
// cluster that turned cp into an hours-long crawl that only errored at close.
func TestChunkedDirtyPagesFailWritesAfterUploadError(t *testing.T) {
	fh := &FileHandle{wfs: &WFS{option: &Option{}}}
	pages := newMemoryChunkPages(fh, 1024)
	defer pages.Destroy()
	pages.hasWrites.Store(true)

	uploadErr := errors.New("assign volume failure: no writable volumes")
	pages.setLastError(uploadErr)

	if _, err := pages.AddPage(0, []byte("x"), true, 1); !errors.Is(err, uploadErr) {
		t.Fatalf("AddPage after upload failure = %v, want sticky %v", err, uploadErr)
	}
	if err := pages.FlushData(); !errors.Is(err, uploadErr) {
		t.Fatalf("FlushData after upload failure = %v, want wrapped %v", err, uploadErr)
	}
	// First failure wins; later errors must not mask the root cause.
	pages.setLastError(errors.New("later error"))
	if err := pages.LastError(); !errors.Is(err, uploadErr) {
		t.Fatalf("LastError = %v, want first error %v", err, uploadErr)
	}
}

type flakySave struct {
	failures []error
	calls    int
	bodies   []string
	onCall   func()
}

func (s *flakySave) saveDataAsChunk(util.FullPath) filer.SaveDataAsChunkFunctionType {
	return func(reader io.Reader, name string, offset int64, tsNs int64, _ uint64) (*filer_pb.FileChunk, error) {
		body, _ := io.ReadAll(reader)
		s.bodies = append(s.bodies, string(body))
		s.calls++
		if s.onCall != nil {
			s.onCall()
		}
		if s.calls <= len(s.failures) {
			return nil, s.failures[s.calls-1]
		}
		return &filer_pb.FileChunk{FileId: "1,01", Offset: offset, Size: uint64(len(body)), ModifiedTsNs: tsNs}, nil
	}
}

func newUploadTestPages(t *testing.T, writeback bool, save *flakySave) *ChunkedDirtyPages {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	wfs.option.WritebackCache = writeback
	fh := newFileHandle(wfs, 1, 2, &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{}})
	fh.RememberPath("/dir/f")
	pages := newMemoryChunkPages(fh, 1024)
	t.Cleanup(pages.Destroy)
	pages.saveDataAsChunk = save.saveDataAsChunk
	return pages
}

var errVolumeRefused = fmt.Errorf("upload data: %w", &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED})

// filerProxyOutage is what a filer proxy sends when it cannot reach the
// volume server: a 500 with an empty body.
func filerProxyOutage(t *testing.T) error {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	_, err := operation.NewUploaderWithHttpClient(server.Client()).UploadData(context.Background(), []byte("hello"),
		&operation.UploadOption{UploadUrl: server.URL, MaxAttempts: 1})
	if err == nil {
		t.Fatal("upload to the failing proxy succeeded")
	}
	return fmt.Errorf("upload data: %w", err)
}

// close() has already returned for a writeback handle, so a volume outage must
// not drop the buffered chunk: the same bytes go out again once it ends.
func TestChunkedDirtyPagesWritebackRetriesTransientUploadError(t *testing.T) {
	for name, outage := range map[string]error{
		"volume refused":  errVolumeRefused,
		"filer proxy 500": filerProxyOutage(t),
		// With no volume server left the assign keeps timing out, and the
		// filer client gives up after its own retries.
		"assign timed out": fmt.Errorf("upload data: filerGrpcAddress assign volume: %w",
			status.Error(codes.Unavailable, "filer 127.0.0.1:18888: call timed out")),
	} {
		t.Run(name, func(t *testing.T) {
			save := &flakySave{failures: []error{outage}}
			pages := newUploadTestPages(t, true, save)

			pages.saveChunkedFileIntervalToStorage(util.NewBytesReader([]byte("hello")), 0, 5, 1, func() {})

			if err := pages.LastError(); err != nil {
				t.Fatalf("LastError = %v, want the retried upload to succeed", err)
			}
			if save.calls != 2 || save.bodies[1] != "hello" {
				t.Fatalf("uploads = %d with bodies %q, want a second upload of the same bytes", save.calls, save.bodies)
			}
			if chunks := pages.fh.GetEntry().GetChunks(); len(chunks) != 1 || chunks[0].Size != 5 {
				t.Fatalf("entry chunks = %v, want the retried chunk", chunks)
			}
		})
	}
}

func TestChunkedDirtyPagesUploadErrorWithoutRetry(t *testing.T) {
	permanent := errors.New("upload data: assign volume failure: no writable volumes")
	readOnly := fmt.Errorf("upload data: assign volume failure path:\"/unavailable/f\": %w",
		filer_pb.AssignVolumeResponseError(&filer_pb.AssignVolumeResponse{
			Error:     "assign volume: read only: /unavailable",
			ErrorCode: filer_pb.FilerError_READ_ONLY,
		}))
	tests := []struct {
		name      string
		writeback bool
		err       error
		discard   func(pages *ChunkedDirtyPages)
		wantErr   error
	}{
		{name: "sync mode reports the outage to close", err: errVolumeRefused},
		{name: "writeback permanent error", writeback: true, err: permanent},
		{name: "writeback read-only path", writeback: true, err: readOnly},
		{name: "writeback pages discarded mid-upload", writeback: true, err: errVolumeRefused,
			discard: func(pages *ChunkedDirtyPages) { pages.Destroy() }},
		{name: "writeback pages discarded during the retry wait", writeback: true, err: errVolumeRefused,
			discard: func(pages *ChunkedDirtyPages) { time.AfterFunc(100*time.Millisecond, pages.Destroy) },
			wantErr: errDirtyPagesDiscarded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			save := &flakySave{failures: []error{tt.err}}
			pages := newUploadTestPages(t, tt.writeback, save)
			if tt.discard != nil {
				save.onCall = func() { tt.discard(pages) }
			}
			wantErr := tt.err
			if tt.wantErr != nil {
				wantErr = tt.wantErr
			}

			pages.saveChunkedFileIntervalToStorage(util.NewBytesReader([]byte("hello")), 0, 5, 1, func() {})

			if save.calls != 1 {
				t.Fatalf("uploads = %d, want 1", save.calls)
			}
			if err := pages.LastError(); !errors.Is(err, wantErr) {
				t.Fatalf("LastError = %v, want %v", err, wantErr)
			}
			// A failed upload dropped the bytes, so a read of them fails.
			// Discarded pages were replaced by a truncate or newer content:
			// nothing is lost, and no read may fail over them.
			pages.hasWrites.Store(true)
			_, readErr := pages.ReadDirtyDataAt(make([]byte, 5), 0, 0)
			if lost := tt.discard == nil; errors.Is(readErr, page_writer.ErrDirtyDataUnreadable) != lost {
				t.Fatalf("read of the range after the upload = %v, lost = %v", readErr, lost)
			}
		})
	}
}

var errNoWritableVolumes = errors.New("upload data: assign volume failure: no writable volumes")

// The bytes of a failed upload are in no buffer and in no chunk. A read that
// touches them must fail: served from the stored chunks or as a hole it would
// return bytes the application did not write. A read beside them works, as
// the handle is shared by every open of the file.
func TestChunkedDirtyPagesReadFailsOverAFailedUpload(t *testing.T) {
	pages := newUploadTestPages(t, false, &flakySave{failures: []error{errNoWritableVolumes}})
	pages.hasWrites.Store(true)

	pages.saveChunkedFileIntervalToStorage(util.NewBytesReader(make([]byte, 100)), 300, 100, 1, func() {})

	for _, tc := range []struct {
		name string
		off  int64
		size int
		lost bool
	}{
		{"the range", 300, 100, true},
		{"its first byte", 250, 51, true},
		{"its last byte", 399, 100, true},
		{"a range around it", 0, 1024, true},
		{"the bytes before it", 200, 100, false},
		{"the bytes after it", 400, 100, false},
	} {
		_, err := pages.ReadDirtyDataAt(make([]byte, tc.size), tc.off, 0)
		if tc.lost && (!errors.Is(err, page_writer.ErrDirtyDataUnreadable) || !errors.Is(err, errNoWritableVolumes)) {
			t.Errorf("read of %s = %v; want ErrDirtyDataUnreadable wrapping the upload error", tc.name, err)
		}
		if !tc.lost && err != nil {
			t.Errorf("read of %s = %v; want no error", tc.name, err)
		}
	}
}

// The record of lost ranges stays small whatever fails: ranges that touch
// become one, and past maxLostRanges all of them do. It goes away with the
// pages, and an upload that fails after that records nothing.
func TestChunkedDirtyPagesLostRangesAreMergedAndBounded(t *testing.T) {
	pages := newUploadTestPages(t, false, &flakySave{})
	pages.hasWrites.Store(true)
	pages.setLastError(errNoWritableVolumes)

	for _, r := range []lostRange{{100, 200}, {300, 400}, {200, 300}, {50, 150}, {600, 700}, {0, 10}} {
		pages.addLostRange(r.start, r.stop)
	}
	if want := []lostRange{{0, 10}, {50, 400}, {600, 700}}; !slices.Equal(pages.lostRanges, want) {
		t.Fatalf("lost ranges = %v, want %v", pages.lostRanges, want)
	}

	var unstored []lostRange
	pages.EachUnstored(func(start, stop int64) { unstored = append(unstored, lostRange{start, stop}) })
	if !slices.Equal(unstored, pages.lostRanges) {
		t.Fatalf("unstored = %v, want the lost ranges %v", unstored, pages.lostRanges)
	}

	const intervals = 3 * maxLostRanges
	for i := int64(0); i < intervals; i++ {
		pages.addLostRange(1000+i*10, 1005+i*10)
	}
	if n := len(pages.lostRanges); n > maxLostRanges {
		t.Fatalf("%d lost ranges kept, want at most %d", n, maxLostRanges)
	}
	for i := int64(0); i < intervals; i++ {
		if _, err := pages.ReadDirtyDataAt(make([]byte, 5), 1000+i*10, 0); !errors.Is(err, page_writer.ErrDirtyDataUnreadable) {
			t.Fatalf("read of lost interval %d = %v; want ErrDirtyDataUnreadable", i, err)
		}
	}
	if _, err := pages.ReadDirtyDataAt(make([]byte, 5), 1000+intervals*10, 0); err != nil {
		t.Fatalf("read after the last lost interval = %v; want no error", err)
	}

	pages.Destroy()
	pages.addLostRange(0, 10)
	if _, err := pages.ReadDirtyDataAt(make([]byte, 1024), 0, 0); err != nil || pages.HasLostUploads() {
		t.Fatalf("destroyed pages: read = %v, lost uploads = %v; want neither", err, pages.HasLostUploads())
	}
}

// openFailedUploadHandle opens /f on a WFS with chunks of 1024 bytes and one
// upload slot. The file holds stored, which reads come by through the chunk
// cache. The upload of an interval that starts at failFrom or after it fails as
// on a full cluster; the others store their bytes.
func openFailedUploadHandle(t *testing.T, stored []byte, failFrom int64) (*WFS, *FileHandle) {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	wfs.option.ConcurrentWriters = 1
	wfs.concurrentWriters = util.NewLimitedConcurrentExecutor(1)
	wfs.option.uniqueCacheDirForWrite = t.TempDir()
	cache := chunk_cache.NewTieredChunkCache(256, t.TempDir(), 64, 1024*1024, nil)
	t.Cleanup(cache.Shutdown)
	wfs.chunkCache = cache

	path := util.FullPath("/f")
	inode := wfs.inodeToPath.Lookup(path, 1, false, false, 0, true)
	entry := &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: uint64(len(stored)), Inode: inode}}
	key := uint64(1)
	if len(stored) > 0 {
		chunk := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: key, Cookie: 1}, Size: uint64(len(stored)), ModifiedTsNs: 1}
		cache.SetChunk(chunk.GetFileIdString(), stored)
		entry.Chunks = []*filer_pb.FileChunk{chunk}
	}
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, entry, 0, 0)
	fh.RememberPath(path)
	t.Cleanup(fh.dirtyPages.Destroy)
	// The uploads run one at a time, in the one slot.
	fh.dirtyPages.randomWriter.(*ChunkedDirtyPages).saveDataAsChunk = func(util.FullPath) filer.SaveDataAsChunkFunctionType {
		return func(reader io.Reader, _ string, offset int64, tsNs int64, _ uint64) (*filer_pb.FileChunk, error) {
			body, err := io.ReadAll(reader)
			if err != nil {
				return nil, err
			}
			if offset >= failFrom {
				return nil, errNoWritableVolumes
			}
			key++
			chunk := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: key, Cookie: 1}, Offset: offset, Size: uint64(len(body)), ModifiedTsNs: tsNs}
			cache.SetChunk(chunk.GetFileIdString(), body)
			return chunk, nil
		}
	}
	return wfs, fh
}

// waitForUploadSlot returns when the uploads started so far are over and their
// chunks have left the upload pipeline: the one upload slot is free only then.
func waitForUploadSlot(wfs *WFS) {
	done := make(chan struct{})
	wfs.concurrentWriters.Execute(func() { close(done) })
	<-done
}

// A chunk whose pages were discarded while it uploaded must not reappear in
// the handle's entry, e.g. after a truncate replaced the content.
func TestChunkedDirtyPagesDiscardedUploadNotAttached(t *testing.T) {
	save := &flakySave{}
	pages := newUploadTestPages(t, true, save)
	save.onCall = pages.Destroy

	pages.saveChunkedFileIntervalToStorage(util.NewBytesReader([]byte("hello")), 0, 5, 1, func() {})

	if chunks := pages.fh.GetEntry().GetChunks(); len(chunks) != 0 {
		t.Fatalf("entry chunks = %v, want none from discarded pages", chunks)
	}
}
