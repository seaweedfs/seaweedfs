//go:build !freebsd

package mount

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// volumeCountingFiler counts what a chunk read or upload starts with: volume
// lookups and assigns, and reads through the filer's HTTP proxy.
type volumeCountingFiler struct {
	*attributeCASFiler
	volumeCalls atomic.Int64
}

func (f *volumeCountingFiler) LookupVolume(context.Context, *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	f.volumeCalls.Add(1)
	return nil, fmt.Errorf("no volumes here")
}

func (f *volumeCountingFiler) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	f.volumeCalls.Add(1)
	return nil, fmt.Errorf("no volumes here")
}

func (f *volumeCountingFiler) stored() *filer_pb.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	return proto.Clone(f.entry).(*filer_pb.Entry)
}

// overQuotaHandle is a mount over its quota with current stored as /dir/file
// and open as inode 42.
func overQuotaHandle(t *testing.T, writeback bool, current *filer_pb.Entry) (*WFS, *FileHandle, *volumeCountingFiler) {
	t.Helper()
	atomic.StoreInt64(&uncommittedBytes, 0)
	t.Cleanup(func() { atomic.StoreInt64(&uncommittedBytes, 0) })
	wfs := newInvalidateTestWFS(t)
	wfs.option.WritebackCache = writeback
	wfs.option.Quota = 100
	wfs.IsOverQuota = true
	fake := &volumeCountingFiler{attributeCASFiler: &attributeCASFiler{entry: proto.Clone(current).(*filer_pb.Entry)}}
	startFakeFiler(t, wfs, fake)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fake.volumeCalls.Add(1)
		http.Error(w, "no volumes here", http.StatusServiceUnavailable)
	}))
	t.Cleanup(proxy.Close)
	_, grpcPort, found := strings.Cut(wfs.option.FilerAddresses[0].ToGrpcAddress(), "127.0.0.1:")
	if !found {
		t.Fatalf("fake filer at %s, want 127.0.0.1", wfs.option.FilerAddresses[0])
	}
	wfs.option.FilerAddresses[0] = pb.ServerAddress(strings.TrimPrefix(proxy.URL, "http://") + "." + grpcPort)
	path := util.FullPath("/dir/file")
	wfs.inodeToPath.Lookup(util.FullPath("/dir"), 1, true, false, 0, false)
	wfs.inodeToPath.Lookup(path, 1, false, false, 42, true)
	wfs.inodeToPath.MarkChildrenCached(util.FullPath("/dir"))
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/dir", current), 1); err != nil {
		t.Fatal(err)
	}
	local := proto.Clone(current).(*filer_pb.Entry)
	wfs.mapPbIdFromFilerToLocal(local)
	fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, 42, local, 0, 0)
	fh.baseEntry.Store(proto.Clone(local).(*filer_pb.Entry))
	fh.RememberPath(path)
	t.Cleanup(fh.dirtyPages.Destroy)
	return wfs, fh, fake
}

// Over quota, a truncate through an open handle to the file's size or below
// is stored before the reply, with the writeback cache too, whose close flush
// would refuse it. Growing the file, a call without a size, and a truncate of
// a handle holding other unstored changes are refused before anything is cut.
func TestSetAttrOverQuotaStoresShrink(t *testing.T) {
	for _, tc := range []struct {
		name    string
		valid   uint32
		size    uint64
		dirty   bool // the handle holds an unstored change
		written bool // the handle was written earlier and its data stored
		want    fuse.Status
		stored  uint64
	}{
		{name: "truncate to 0", valid: fuse.FATTR_SIZE, size: 0, want: fuse.OK, stored: 0},
		{name: "shrink with a mode change", valid: fuse.FATTR_SIZE | fuse.FATTR_MODE, size: 300, want: fuse.OK, stored: 300},
		{name: "a handle written earlier", valid: fuse.FATTR_SIZE, size: 0, written: true, want: fuse.OK, stored: 0},
		{name: "grow", valid: fuse.FATTR_SIZE, size: 1000, want: fuse.Status(syscall.ENOSPC), stored: 768},
		{name: "mode change only", valid: fuse.FATTR_MODE, want: fuse.Status(syscall.ENOSPC), stored: 768},
		{name: "a handle with an unstored change", valid: fuse.FATTR_SIZE, size: 0, dirty: true, want: fuse.Status(syscall.ENOSPC), stored: 768},
	} {
		for _, writeback := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/writeback=%t", tc.name, writeback), func(t *testing.T) {
				wfs, fh, fake := overQuotaHandle(t, writeback, attributeAppendEntry(3)) // 768 bytes
				fh.dirtyMetadata.Store(tc.dirty)
				fh.dirtyPages.randomWriter.(*ChunkedDirtyPages).hasWrites.Store(tc.written)
				in := &fuse.SetAttrIn{}
				in.NodeId, in.Valid, in.Size, in.Mode = 42, tc.valid, tc.size, 0100600
				if got := wfs.SetAttr(nil, in, &fuse.AttrOut{}); got != tc.want {
					t.Fatalf("SetAttr: got %v, want %v", got, tc.want)
				}
				stored := fake.stored().Attributes
				if stored.FileSize != tc.stored || (stored.FileMode&0777 == 0600) != (tc.want == fuse.OK && tc.valid&fuse.FATTR_MODE != 0) {
					t.Fatalf("stored size %d mode %o, want size %d", stored.FileSize, stored.FileMode, tc.stored)
				}
				// stored before the reply, and a refused call leaves the handle as it was
				if got := fh.GetEntry().GetEntry().Attributes.FileSize; got != tc.stored || tc.want == fuse.OK && fh.dirtyMetadata.Load() {
					t.Fatalf("handle size %d, dirty %t", got, fh.dirtyMetadata.Load())
				}
			})
		}
	}
}

// The flush of a cut made over quota stores it only while no write came
// after it, checked under the flush's locks, refuses at once otherwise, and
// uploads nothing: no pages, no merge of overlapping chunks, no manifest.
func TestOverQuotaCutFlushStoresOnlyTheCut(t *testing.T) {
	chunks := func(n int, size func(i int) uint64) *filer_pb.Entry {
		e := attributeAppendEntry(0)
		for i := 0; i < n; i++ {
			e.Chunks = append(e.Chunks, &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: uint64(i + 1), Cookie: 1}, Offset: int64(i), Size: size(i), ModifiedTsNs: int64(i + 1)})
		}
		e.Attributes.FileSize = filer.TotalSize(e.Chunks)
		return e
	}
	overlapping := chunks(3, func(i int) uint64 { return uint64(300 - 2*i) })
	many := chunks(filer.ManifestBatch+1, func(int) uint64 { return 1 })
	for _, tc := range []struct {
		name   string
		entry  *filer_pb.Entry
		change func(wfs *WFS, fh *FileHandle)
		want   fuse.Status
	}{
		{"the cut alone, overlapping chunks", overlapping, func(*WFS, *FileHandle) {}, fuse.OK},
		{"the cut alone, more chunks than a manifest batch", many, func(*WFS, *FileHandle) {}, fuse.OK},
		{"a write after the cut", overlapping, func(_ *WFS, fh *FileHandle) { fh.pageWrites.Add(1) }, fuse.Status(syscall.ENOSPC)},
		{"a fallocate after the cut, back under quota for it", overlapping, func(wfs *WFS, fh *FileHandle) {
			quota := wfs.option.Quota
			wfs.IsOverQuota, wfs.option.Quota = false, 1<<20
			defer func() { wfs.IsOverQuota, wfs.option.Quota = true, quota }()
			in := &fuse.FallocateIn{Fh: uint64(fh.fh), Length: 4096}
			in.NodeId = 42
			if got := wfs.Fallocate(nil, in); got != fuse.OK {
				t.Fatalf("Fallocate: %v", got)
			}
		}, fuse.Status(syscall.ENOSPC)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// the handle as a cut left it; the filer still has the size before
			before := proto.Clone(tc.entry).(*filer_pb.Entry)
			before.Attributes.FileSize++
			wfs, fh, fake := overQuotaHandle(t, true, before)
			fh.SetEntry(proto.Clone(tc.entry).(*filer_pb.Entry))
			fh.dirtyMetadata.Store(true)
			fh.dirtyContent = true
			cut := &overQuotaCut{writes: fh.pageWrites.Load(), size: filer.FileSize(tc.entry)}
			tc.change(wfs, fh)
			start := time.Now()
			got := wfs.doFlush(withOverQuotaCut(context.Background(), cut), fh, 0, 0, false, metadataFlushTimeout)
			// a retried refusal would wait 1s, 2s and 4s first
			if elapsed := time.Since(start); got != fuse.OK && elapsed > 5*time.Second {
				t.Fatalf("the refusal took %v: it is not retried", elapsed)
			}
			want := before.Attributes.FileSize
			if tc.want == fuse.OK {
				want = tc.entry.Attributes.FileSize
			}
			if got != tc.want || fake.stored().Attributes.FileSize != want {
				t.Fatalf("flush %v, stored size %d; want %v, %d", got, fake.stored().Attributes.FileSize, tc.want, want)
			}
			if n := fake.volumeCalls.Load(); n != 0 {
				t.Fatalf("the flush started %d chunk reads or uploads", n)
			}
		})
	}
}

// Without an open handle the new size is saved by path.
func TestTruncateByPathOverQuotaAllowsShrink(t *testing.T) {
	for _, tc := range []struct {
		size uint64
		want fuse.Status
		kept uint64
	}{
		{0, fuse.OK, 0},
		{2000, fuse.Status(syscall.ENOSPC), 1024},
	} {
		t.Run(fmt.Sprint(tc.size), func(t *testing.T) {
			atomic.StoreInt64(&uncommittedBytes, 0)
			stored := attributeAppendEntry(4) // 1024 bytes
			wfs, fake := staleEntryMount(t, proto.Clone(stored).(*filer_pb.Entry), stored)
			wfs.option.Quota = 100
			wfs.IsOverQuota = true
			if code := staleTruncate(wfs, tc.size); code != tc.want {
				t.Fatalf("truncate: got %v, want %v", code, tc.want)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if got := fake.entry.Attributes.FileSize; got != tc.kept {
				t.Fatalf("stored size: got %d, want %d", got, tc.kept)
			}
		})
	}
}

// Like a truncate, a fallocate past the quota is refused before it uses the
// quota up for every other file of the mount.
func TestFallocatePastTheQuotaIsRefused(t *testing.T) {
	wfs, fh, _ := overQuotaHandle(t, true, attributeAppendEntry(0))
	wfs.IsOverQuota = false
	wfs.option.Quota = 1 << 20
	wfs.ResetUncommittedBytes()
	t.Cleanup(wfs.ResetUncommittedBytes)
	size := filer.FileSize(fh.GetEntry().GetEntry())

	in := &fuse.FallocateIn{Fh: uint64(fh.fh), Length: size + 1<<20 + 1}
	in.NodeId = 42
	if got := wfs.Fallocate(nil, in); got != fuse.Status(syscall.ENOSPC) {
		t.Errorf("one byte past the quota: %v, want ENOSPC", got)
	}
	if got := filer.FileSize(fh.GetEntry().GetEntry()); got != size || wfs.IsOverQuotaWithUncommitted() {
		t.Errorf("after the refusal the file has %d bytes, want %d, and the mount is over quota: %t", got, size, wfs.IsOverQuotaWithUncommitted())
	}
	in.Length--
	if got := wfs.Fallocate(nil, in); got != fuse.OK {
		t.Errorf("up to the quota: %v", got)
	}
}
