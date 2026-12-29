//go:build !freebsd

package mount

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// partlyStored is an open file of 1024 bytes in four chunks. A page chunk has
// 1024 bytes as well: a write that fills one starts its upload, which waits if
// its offset is in held, and fails if it is in lost.
type partlyStored struct {
	*testing.T
	wfs  *WFS
	fh   *FileHandle
	peer *g6ConditionalPeer
	held map[int64]chan struct{}
	lost map[int64]bool

	uploads sync.Mutex
}

func openPartlyStored(t *testing.T, content string, held, lost []int64, writeback ...bool) *partlyStored {
	base := attributeAppendEntry(4)
	base.CommitTsNs = 100
	if content != "" {
		base.Content, base.Chunks, base.Attributes.FileSize = []byte(content), nil, uint64(len(content))
	}
	r := &partlyStored{T: t, wfs: newInvalidateTestWFS(t), held: make(map[int64]chan struct{}), lost: make(map[int64]bool)}
	r.peer = &g6ConditionalPeer{entry: proto.Clone(base).(*filer_pb.Entry), blobs: make(map[string][]byte)}
	for _, c := range base.Chunks {
		r.peer.blobs[c.GetFileIdString()] = bytes.Repeat([]byte{'O'}, 256)
	}
	w := r.wfs
	w.option.WritebackCache = len(writeback) > 0 && writeback[0]
	w.option.CacheDirForWrite = t.TempDir()
	w.option.ConcurrentWriters = 8
	w.concurrentWriters = util.NewLimitedConcurrentExecutor(8)
	w.posixLocks = NewPosixLockTable()
	startFakeFiler(t, w, r.peer)
	w.inodeToPath.Lookup("/dir", 1, true, false, 0, false)
	w.inodeToPath.Lookup("/dir/file", 1, false, false, 42, true)
	w.inodeToPath.MarkChildrenCached("/dir")
	require.NoError(t, w.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/dir", proto.Clone(base).(*filer_pb.Entry)), 1))
	out := &fuse.OpenOut{}
	require.Equal(t, fuse.OK, w.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: 42}, Flags: syscall.O_RDWR}, out))
	r.fh = w.GetHandle(FileHandleId(out.Fh))

	for _, offset := range held {
		r.held[offset] = make(chan struct{})
	}
	for _, offset := range lost {
		r.lost[offset] = true
	}
	g6AppendUploader(t, r.fh, 100, r.peer)
	pages := r.fh.dirtyPages.randomWriter.(*ChunkedDirtyPages)
	upload := pages.saveDataAsChunk
	pages.saveDataAsChunk = func(p util.FullPath) filer.SaveDataAsChunkFunctionType {
		return func(reader io.Reader, name string, offset, ts int64, size uint64) (*filer_pb.FileChunk, error) {
			if wait := r.held[offset]; wait != nil {
				<-wait
			}
			if r.lost[offset] {
				return nil, errors.New("volume server is gone")
			}
			r.uploads.Lock()
			defer r.uploads.Unlock()
			return upload(p)(reader, name, offset, ts, size)
		}
	}
	t.Cleanup(r.release)
	return r
}

// release lets the uploads go on that wait.
func (r *partlyStored) release() {
	for _, wait := range r.held {
		select {
		case <-wait:
		default:
			close(wait)
		}
	}
}

func (r *partlyStored) write(offset int64, value byte, size int) {
	r.Helper()
	n, code := r.wfs.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: uint64(r.fh.fh), Offset: uint64(offset), Size: uint32(size)}, bytes.Repeat([]byte{value}, size))
	require.Equal(r, fuse.OK, code)
	require.EqualValues(r, size, n)
}

func (r *partlyStored) allocate(size uint64) {
	r.Helper()
	require.Equal(r, fuse.OK, r.wfs.Fallocate(nil, &fuse.FallocateIn{InHeader: fuse.InHeader{NodeId: 42}, Fh: uint64(r.fh.fh), Length: size}))
}

func (r *partlyStored) truncate(size uint64) {
	r.Helper()
	in := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: 42}, Valid: fuse.FATTR_SIZE | fuse.FATTR_FH, Fh: uint64(r.fh.fh), Size: size}}
	require.Equal(r, fuse.OK, r.wfs.SetAttr(nil, in, &fuse.AttrOut{}))
}

// uploaded waits until the handle has n chunks and no upload runs but the held.
func (r *partlyStored) uploaded(n int) {
	r.Helper()
	require.Eventually(r, func() bool {
		r.fh.entry.RLock()
		defer r.fh.entry.RUnlock()
		return len(r.fh.entry.Chunks) == n
	}, 5*time.Second, time.Millisecond)
}

// flushPeriodically runs the periodic flush once and returns what everybody
// else reads then.
func (r *partlyStored) flushPeriodically() string {
	r.Helper()
	require.NoError(r, r.wfs.flushFileMetadata(r.fh))
	return r.stored()
}

func (r *partlyStored) stored() string {
	r.peer.mu.Lock()
	defer r.peer.mu.Unlock()
	if len(r.peer.entry.Content) > 0 {
		require.Empty(r, r.peer.entry.Chunks)
		return string(r.peer.entry.Content)
	}
	return string(g6StoredBytes(r.T, r.peer))
}

// The periodic flush ends the file where the first byte belongs that is not
// stored yet, and the flush of a close stores all of it.
func TestPeriodicFlushEndsBeforeWhatIsNotStored(t *testing.T) {
	is := func(value string, n int) string { return strings.Repeat(value, n) }
	for _, c := range []struct {
		name   string
		held   []int64
		change func(r *partlyStored)
		chunks int // the handle has by then
		want   string
		last   string
	}{
		{"the end is buffered", nil, func(r *partlyStored) {
			r.write(1024, 'a', 1024)
			r.write(2048, 'b', 100)
		}, 5, is("O", 1024) + is("a", 1024), is("O", 1024) + is("a", 1024) + is("b", 100)},
		{"a chunk before the end is on its way", []int64{2048}, func(r *partlyStored) {
			r.write(1024, 'a', 1024)
			r.write(2048, 'b', 1024)
			r.write(3072, 'c', 1024)
		}, 6, is("O", 1024) + is("a", 1024), is("O", 1024) + is("a", 1024) + is("b", 1024) + is("c", 1024)},
		{"a part of the end is written again", nil, func(r *partlyStored) {
			r.write(1024, 'a', 1024)
			r.uploaded(5)
			r.write(1500, 'b', 100)
		}, 5, is("O", 1024) + is("a", 1024), is("O", 1024) + is("a", 476) + is("b", 100) + is("a", 448)},
		{"what the filer has is written again", nil, func(r *partlyStored) {
			r.write(1024, 'a', 1024)
			r.write(500, 'b', 100)
		}, 5, is("O", 1024) + is("a", 1024), is("O", 500) + is("b", 100) + is("O", 424) + is("a", 1024)},
		{"chunks that came out of order are written again", nil, func(r *partlyStored) {
			r.write(2048, 'b', 1024)
			r.uploaded(5)
			r.write(1024, 'a', 1024)
			r.uploaded(6)
			r.write(1500, 'c', 1000)
		}, 6, is("O", 1024) + is("a", 1024) + is("b", 1024), is("O", 1024) + is("a", 476) + is("c", 1000) + is("b", 572)},
		{"nothing was written in between", nil, func(r *partlyStored) {
			r.write(2048, 'a', 1024)
		}, 5, is("O", 1024) + is("\x00", 1024) + is("a", 1024), is("O", 1024) + is("\x00", 1024) + is("a", 1024)},
		{"a write reaches back into what the filer has", nil, func(r *partlyStored) {
			r.write(1000, 'a', 100)
			r.write(2048, 'b', 1024)
		}, 5, is("O", 1024), is("O", 1000) + is("a", 100) + is("\x00", 948) + is("b", 1024)},
		{"the file was cut before", nil, func(r *partlyStored) {
			r.truncate(256)
			r.write(256, 'a', 100)
			r.write(1024, 'b', 1024)
		}, 2, is("O", 256), is("O", 256) + is("a", 100) + is("\x00", 668) + is("b", 1024)},
		{"a truncate has grown the file", nil, func(r *partlyStored) {
			r.write(1024, 'a', 1024)
			r.uploaded(5)
			r.truncate(4000)
			r.write(2048, 'b', 100)
		}, 5, is("O", 1024) + is("a", 1024) + is("\x00", 1952), is("O", 1024) + is("a", 1024) + is("b", 100) + is("\x00", 1852)},
		// With -writebackCache a truncate is stored by the next flush.
		{"a cut that is not stored yet", nil, func(r *partlyStored) {
			r.truncate(256)
			r.write(256, 'a', 100)
			r.write(1024, 'b', 1024)
		}, 2, is("O", 256), is("O", 256) + is("a", 100) + is("\x00", 668) + is("b", 1024)},
		{"a growth that is not stored yet", nil, func(r *partlyStored) {
			r.write(1024, 'a', 1024)
			r.uploaded(5)
			r.truncate(4000)
			r.write(2048, 'b', 100)
		}, 5, is("O", 1024) + is("a", 1024), is("O", 1024) + is("a", 1024) + is("b", 100) + is("\x00", 1852)},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := openPartlyStored(t, "", c.held, nil, strings.HasSuffix(c.name, "not stored yet"))
			c.change(r)
			r.uploaded(c.chunks)
			require.Equal(t, c.want, r.flushPeriodically())
			require.EqualValues(t, len(c.last), r.fh.entry.Attributes.FileSize, "size here")
			r.release()
			require.Equal(t, fuse.OK, r.wfs.doFlush(context.Background(), r.fh, 1000, 20, false, 0))
			require.Equal(t, c.last, r.stored())
		})
	}
}

// An fsync or a close stores what was written before it, also when a write that
// comes before its publication leaves a hole ahead of that.
func TestFlushStoresWhatWasThereBeforeARacingWrite(t *testing.T) {
	o, b := strings.Repeat("O", 1024), strings.Repeat("b", 1024)
	r := openPartlyStored(t, "", nil, nil)
	r.write(2048, 'b', 1024)
	require.NoError(t, r.fh.dirtyPages.FlushData())
	publication := &contentPublication{writes: r.fh.pageWrites.Load()}
	r.write(1024, 'a', 100)
	r.write(3072, 'c', 100)
	require.NoError(t, r.wfs.flushMetadataToFiler(context.Background(), r.fh, "/dir", "file", 1000, 20, nil, publication))
	require.Equal(t, o+strings.Repeat("\x00", 1024)+b, r.stored())
	require.Equal(t, fuse.OK, r.wfs.doFlush(context.Background(), r.fh, 1000, 20, false, 0))
	require.Equal(t, o+strings.Repeat("a", 100)+strings.Repeat("\x00", 924)+b+strings.Repeat("c", 100), r.stored())
}

// A chunk that nothing names is taken for an orphan after a while. One that a
// periodic flush has left out goes out with the next, hole or not.
func TestPeriodicFlushLeavesAChunkOutOnce(t *testing.T) {
	o, b, c := strings.Repeat("O", 1024), strings.Repeat("b", 1024), strings.Repeat("c", 1024)
	hole := strings.Repeat("\x00", 1024)
	r := openPartlyStored(t, "", []int64{1024, 3072}, nil)
	r.write(1024, 'a', 1024)
	r.write(2048, 'b', 1024)
	r.uploaded(5)
	require.Equal(t, o, r.flushPeriodically())
	r.write(3072, 'x', 1024)
	r.write(4096, 'c', 1024)
	r.uploaded(6)
	require.Equal(t, o+hole+b, r.flushPeriodically(), "the chunk left out before, but not the one since")
	require.Equal(t, o+hole+b+hole+c, r.flushPeriodically())
	r.release()
	require.Equal(t, fuse.OK, r.wfs.doFlush(context.Background(), r.fh, 1000, 20, false, 0))
	require.Equal(t, o+strings.Repeat("a", 1024)+b+strings.Repeat("x", 1024)+c, r.stored())
}

// Bytes that a failed upload has dropped are in no later flush either, so no
// periodic one stores zeros in their place.
func TestPeriodicFlushAfterALostUploadStoresNothing(t *testing.T) {
	r := openPartlyStored(t, "", nil, []int64{1024})
	r.write(2048, 'b', 1024)
	r.uploaded(5)
	r.write(1024, 'a', 1024)
	require.Eventually(t, r.fh.dirtyPages.HasLostUploads, 5*time.Second, time.Millisecond)
	for range 2 {
		require.Equal(t, strings.Repeat("O", 1024), r.flushPeriodically())
	}
}

// The first write to a small file takes its content, which the filer keeps
// inside the entry, along into its chunk. No flush goes out without both.
func TestFlushKeepsInlineContentThatIsBeingUploaded(t *testing.T) {
	const content = "kept inside the entry"
	want := content + strings.Repeat("\x00", 2048-len(content)) + strings.Repeat("b", 1024)
	t.Run("periodic", func(t *testing.T) {
		r := openPartlyStored(t, content, nil, nil)
		r.write(2048, 'b', 1024)
		r.uploaded(1)
		// Uploads of other files that keep failing hold every upload slot.
		retrying, once := make(chan struct{}), sync.Once{}
		retried := func() { once.Do(func() { close(retrying) }) }
		t.Cleanup(retried)
		for range r.wfs.option.ConcurrentWriters {
			r.wfs.concurrentWriters.Execute(func() { <-retrying })
		}
		flushed := make(chan error, 1)
		go func() { flushed <- r.wfs.flushFileMetadata(r.fh) }()
		select {
		case err := <-flushed:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("the periodic flush waits for an upload")
		}
		require.Equal(t, content, r.stored())
		r.write(2048, 'b', 512) // while the seal waits for a slot
		retried()
		require.NoError(t, r.fh.dirtyPages.FlushData())
		require.Equal(t, want, r.flushPeriodically())
	})
	t.Run("of a close", func(t *testing.T) {
		r := openPartlyStored(t, content, nil, nil)
		r.fh.dirtyMetadata.Store(true)
		publication := &contentPublication{writes: r.fh.pageWrites.Load()}
		r.write(2048, 'b', 1024) // after the flush has stored the pages
		require.NoError(t, r.wfs.flushMetadataToFiler(context.Background(), r.fh, "/dir", "file", 1000, 20, nil, publication))
		require.Equal(t, want, r.stored())
	})
	t.Run("whose upload failed", func(t *testing.T) {
		r := openPartlyStored(t, content, nil, []int64{0})
		r.fh.dirtyMetadata.Store(true)
		publication := &contentPublication{writes: r.fh.pageWrites.Load()}
		r.write(int64(len(content)), 'b', 1024-len(content))
		require.Eventually(t, r.fh.dirtyPages.HasLostUploads, 5*time.Second, time.Millisecond)
		require.Error(t, r.wfs.flushMetadataToFiler(context.Background(), r.fh, "/dir", "file", 1000, 20, nil, publication))
		require.Equal(t, content, r.stored())
	})
}

// A periodic flush that names a chunk past bytes still on their way publishes a
// hole that those fill where they were written: the flush that stores them
// cannot append them at the filer's end of the file.
func TestPeriodicFlushPastAHoleEndsTheAppendPath(t *testing.T) {
	r := openPartlyStored(t, "", []int64{1024}, nil)
	out := &fuse.OpenOut{}
	require.Equal(t, fuse.OK, r.wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: 42}, Flags: syscall.O_WRONLY | syscall.O_APPEND}, out))
	require.Same(t, r.fh, r.wfs.GetHandle(FileHandleId(out.Fh)))
	r.write(1024, 'a', 1024)
	r.write(2048, 'b', 1024)
	r.uploaded(5)
	r.fh.nonAppendWrite = false
	require.Equal(t, strings.Repeat("O", 1024), r.flushPeriodically())
	_, appends := r.wfs.appendFlushBase(r.fh)
	require.True(t, appends)
	require.Equal(t, strings.Repeat("O", 1024)+strings.Repeat("\x00", 1024)+strings.Repeat("b", 1024), r.flushPeriodically())
	_, appends = r.wfs.appendFlushBase(r.fh)
	require.False(t, appends)
	r.release()
}

func TestRefusedPeriodicFlushPastAHoleKeepsTheAppendPath(t *testing.T) {
	r := openPartlyStored(t, "", []int64{1024}, nil)
	out := &fuse.OpenOut{}
	require.Equal(t, fuse.OK, r.wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: 42}, Flags: syscall.O_WRONLY | syscall.O_APPEND}, out))
	r.write(1024, 'a', 1024)
	r.write(2048, 'b', 1024)
	r.uploaded(5)
	r.fh.nonAppendWrite = false
	require.Equal(t, strings.Repeat("O", 1024), r.flushPeriodically())
	r.peer.mu.Lock()
	r.peer.refuse = true
	r.peer.mu.Unlock()
	require.ErrorIs(t, r.wfs.flushFileMetadata(r.fh), filer_pb.ErrPreconditionFailed)
	_, appends := r.wfs.appendFlushBase(r.fh)
	require.True(t, appends)
	r.release()
}

// An fsync stores the size a truncate or fallocate gave the file before it,
// also when a write that lands while it flushes the pages is in no chunk yet.
func TestFsyncStoresAGrowthBeforeARacingWrite(t *testing.T) {
	for _, c := range []struct {
		name     string
		at       int64
		periodic bool
		allocate bool
	}{
		{"2048", 2048, false, false},
		{"3900", 3900, false, false},
		{"3950", 3950, false, false},
		{"after a periodic flush without it", 2048, true, false},
		{"fallocate", 2048, false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := openPartlyStored(t, "", []int64{1024}, nil, true)
			sealed := sealedAt(r.fh, 1024)
			if c.allocate {
				r.allocate(4000)
			} else {
				r.truncate(4000)
			}
			r.write(1024, 'a', 100)
			if c.periodic {
				require.Equal(t, strings.Repeat("O", 1024), r.flushPeriodically())
			}
			synced := make(chan fuse.Status)
			go func() { synced <- r.wfs.doFlush(context.Background(), r.fh, 1000, 20, false, 0) }()
			<-sealed
			r.write(c.at, 'b', 100)
			r.release()
			require.Equal(t, fuse.OK, <-synced)
			require.Equal(t, strings.Repeat("O", 1024)+strings.Repeat("a", 100)+strings.Repeat("\x00", 4000-1124), r.stored())
		})
	}
}

// So does its retry, after a write that landed while it waited.
func TestFsyncRetryStoresAGrowthBeforeARacingWrite(t *testing.T) {
	r := openPartlyStored(t, "", nil, nil, true)
	r.truncate(4000)
	r.write(1024, 'a', 100)
	r.peer.mu.Lock()
	r.peer.failing = 1
	r.peer.mu.Unlock()
	oldSleep, waited := metadataFlushSleep, false
	metadataFlushSleep = func(context.Context, time.Duration) { waited = true; r.write(2048, 'b', 100) }
	t.Cleanup(func() { metadataFlushSleep = oldSleep })
	require.Equal(t, fuse.OK, r.wfs.doFlush(context.Background(), r.fh, 1000, 20, false, 0))
	require.True(t, waited)
	require.Equal(t, strings.Repeat("O", 1024)+strings.Repeat("a", 100)+strings.Repeat("\x00", 4000-1124), r.stored())
}

// So does the fsync of a create that no flush has published yet.
func TestFsyncOfACreateStoresAGrowthBeforeARacingWrite(t *testing.T) {
	peer := &g6ConditionalPeer{blobs: make(map[string][]byte)}
	w := newInvalidateTestWFS(t)
	w.option.WritebackCache = true
	w.option.CacheDirForWrite = t.TempDir()
	w.option.ConcurrentWriters = 8
	w.concurrentWriters = util.NewLimitedConcurrentExecutor(8)
	w.posixLocks = NewPosixLockTable()
	startFakeFiler(t, w, peer)
	dir := w.inodeToPath.Lookup("/dir", 1, true, false, 0, false)
	w.inodeToPath.MarkChildrenCached("/")
	w.inodeToPath.MarkChildrenCached("/dir")
	dirEntry := &filer_pb.Entry{Name: "dir", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0777), Inode: dir}}
	require.NoError(t, w.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/", dirEntry), 1))
	out := &fuse.CreateOut{}
	require.Equal(t, fuse.OK, w.Create(nil, &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: dir}, Flags: syscall.O_RDWR, Mode: 0644}, "file", out))
	fh := w.GetHandle(FileHandleId(out.Fh))
	require.Nil(t, fh.baseEntry.Load())
	g6AppendUploader(t, fh, 100, peer)
	held := make(chan struct{})
	sealed := sealedAt(fh, 1024, held)
	in := &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: out.NodeId}, Valid: fuse.FATTR_SIZE | fuse.FATTR_FH, Fh: out.Fh, Size: 4000}}
	require.Equal(t, fuse.OK, w.SetAttr(nil, in, &fuse.AttrOut{}))
	write := func(offset int64, value byte) {
		n, code := w.Write(nil, &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: out.NodeId}, Fh: out.Fh, Offset: uint64(offset), Size: 100}, bytes.Repeat([]byte{value}, 100))
		require.Equal(t, fuse.OK, code)
		require.EqualValues(t, 100, n)
	}
	write(1024, 'a')
	synced := make(chan fuse.Status)
	go func() { synced <- w.doFlush(context.Background(), fh, 1000, 20, false, 0) }()
	<-sealed
	write(2048, 'b')
	close(held)
	require.Equal(t, fuse.OK, <-synced)
	peer.mu.Lock()
	defer peer.mu.Unlock()
	require.Equal(t, strings.Repeat("\x00", 1024)+strings.Repeat("a", 100)+strings.Repeat("\x00", 4000-1124), string(g6StoredBytes(t, peer)))
}

// sealedAt is closed when fh starts to upload the bytes at offset, which wait
// for held then.
func sealedAt(fh *FileHandle, offset int64, held ...chan struct{}) chan struct{} {
	pages := fh.dirtyPages.randomWriter.(*ChunkedDirtyPages)
	upload, sealed := pages.saveDataAsChunk, make(chan struct{})
	pages.saveDataAsChunk = func(p util.FullPath) filer.SaveDataAsChunkFunctionType {
		return func(reader io.Reader, name string, at, ts int64, size uint64) (*filer_pb.FileChunk, error) {
			if at == offset {
				close(sealed)
				for _, wait := range held {
					<-wait
				}
			}
			return upload(p)(reader, name, at, ts, size)
		}
	}
	return sealed
}

// A byte on its way to storage fills a hole only where no chunk of the entry
// holds it: its upload may have attached one since.
func TestUnstoredHole(t *testing.T) {
	chunk := func(offset, size int64) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{Offset: offset, Size: uint64(size)}
	}
	entry := func(size uint64, chunks ...*filer_pb.FileChunk) *filer_pb.Entry {
		return &filer_pb.Entry{Chunks: chunks, Attributes: &filer_pb.FuseAttributes{FileSize: size}}
	}
	manifest := chunk(0, 4000)
	manifest.IsChunkManifest = true
	for _, c := range []struct {
		name  string
		entry *filer_pb.Entry
		hole  bool
	}{
		{"attached since", entry(2048, chunk(0, 1024), chunk(1024, 1024)), false},
		{"in no chunk", entry(4000, chunk(0, 1024), chunk(2048, 1952)), true},
		{"past the end", entry(1024, chunk(0, 1024)), false},
		{"partly held", entry(2048, chunk(0, 1024), chunk(1024, 512)), true},
		{"in a manifest", entry(4000, manifest), true},
	} {
		require.Equal(t, c.hole, unstoredHole(c.entry, [][2]int64{{1024, 2048}}), c.name)
	}
}
