package mount

import (
	"bytes"
	"errors"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/mount/page_writer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestUncommittedBytesTracking(t *testing.T) {
	// Reset the global counter
	atomic.StoreInt64(&uncommittedBytes, 0)

	wfs := &WFS{
		option: &Option{
			Quota: 100 * 1024 * 1024, // 100MB
		},
	}

	// Test AddUncommittedBytes
	wfs.AddUncommittedBytes(1024)
	if got := wfs.GetUncommittedBytes(); got != 1024 {
		t.Errorf("AddUncommittedBytes: got %d, want 1024", got)
	}

	// Test accumulation
	wfs.AddUncommittedBytes(2048)
	if got := wfs.GetUncommittedBytes(); got != 3072 {
		t.Errorf("AddUncommittedBytes accumulation: got %d, want 3072", got)
	}

	// Test SubtractUncommittedBytes
	wfs.SubtractUncommittedBytes(1024)
	if got := wfs.GetUncommittedBytes(); got != 2048 {
		t.Errorf("SubtractUncommittedBytes: got %d, want 2048", got)
	}

	// Test ResetUncommittedBytes
	wfs.ResetUncommittedBytes()
	if got := wfs.GetUncommittedBytes(); got != 0 {
		t.Errorf("ResetUncommittedBytes: got %d, want 0", got)
	}
}

func TestUncommittedBytesDoesNotGoNegative(t *testing.T) {
	atomic.StoreInt64(&uncommittedBytes, 0)

	wfs := &WFS{
		option: &Option{
			Quota: 100 * 1024 * 1024,
		},
	}

	wfs.AddUncommittedBytes(100)
	wfs.SubtractUncommittedBytes(200) // Try to subtract more than available

	if got := wfs.GetUncommittedBytes(); got < 0 {
		t.Errorf("uncommittedBytes went negative: got %d", got)
	}
}

func TestIsOverQuotaWithUncommitted(t *testing.T) {
	atomic.StoreInt64(&uncommittedBytes, 0)

	tests := []struct {
		name        string
		quota       int64
		usedSize    uint64
		uncommitted int64
		isOverQuota bool
		want        bool
	}{
		{
			name:        "no quota set",
			quota:       0,
			usedSize:    1000,
			uncommitted: 1000,
			isOverQuota: false,
			want:        false,
		},
		{
			name:        "under quota",
			quota:       1000,
			usedSize:    400,
			uncommitted: 400,
			isOverQuota: false,
			want:        false,
		},
		{
			name:        "over quota with uncommitted",
			quota:       1000,
			usedSize:    600,
			uncommitted: 500,
			isOverQuota: false,
			want:        true,
		},
		{
			name:        "already over quota flag set",
			quota:       1000,
			usedSize:    500,
			uncommitted: 0,
			isOverQuota: true,
			want:        true,
		},
		{
			name:        "exactly at quota",
			quota:       1000,
			usedSize:    500,
			uncommitted: 500,
			isOverQuota: false,
			want:        false,
		},
		{
			name:        "one byte over quota",
			quota:       1000,
			usedSize:    500,
			uncommitted: 501,
			isOverQuota: false,
			want:        true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			atomic.StoreInt64(&uncommittedBytes, tt.uncommitted)

			wfs := &WFS{
				option: &Option{
					Quota: tt.quota,
				},
				IsOverQuota: tt.isOverQuota,
			}
			wfs.stats.UsedSize = tt.usedSize

			got := wfs.IsOverQuotaWithUncommitted()
			if got != tt.want {
				t.Errorf("IsOverQuotaWithUncommitted() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestGetQuotaCheckInterval(t *testing.T) {
	atomic.StoreInt64(&uncommittedBytes, 0)

	tests := []struct {
		name        string
		quota       int64
		usedSize    uint64
		uncommitted int64
		wantFast    bool
	}{
		{
			name:        "no quota",
			quota:       0,
			usedSize:    0,
			uncommitted: 0,
			wantFast:    false,
		},
		{
			name:        "under 90% threshold",
			quota:       1000,
			usedSize:    800,
			uncommitted: 0,
			wantFast:    false,
		},
		{
			name:        "at 90% threshold",
			quota:       1000,
			usedSize:    900,
			uncommitted: 0,
			wantFast:    true,
		},
		{
			name:        "over 90% with uncommitted",
			quota:       1000,
			usedSize:    500,
			uncommitted: 410,
			wantFast:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			atomic.StoreInt64(&uncommittedBytes, tt.uncommitted)

			wfs := &WFS{
				option: &Option{
					Quota: tt.quota,
				},
			}
			wfs.stats.UsedSize = tt.usedSize

			got := wfs.getQuotaCheckInterval()
			if tt.wantFast && got != fastQuotaCheckInterval {
				t.Errorf("getQuotaCheckInterval() = %v, want fast interval %v", got, fastQuotaCheckInterval)
			}
			if !tt.wantFast && got != defaultQuotaCheckInterval {
				t.Errorf("getQuotaCheckInterval() = %v, want default interval %v", got, defaultQuotaCheckInterval)
			}
		})
	}
}

func TestNoQuotaTrackingWhenDisabled(t *testing.T) {
	atomic.StoreInt64(&uncommittedBytes, 0)

	wfs := &WFS{
		option: &Option{
			Quota: 0, // No quota
		},
	}

	// Should not track when quota is disabled
	wfs.AddUncommittedBytes(1000)
	if got := wfs.GetUncommittedBytes(); got != 0 {
		t.Errorf("Should not track uncommitted bytes when quota disabled: got %d", got)
	}
}

// acceptingDirtyPages takes every page and keeps none.
type acceptingDirtyPages struct {
	page_writer.DirtyPages
}

func (p *acceptingDirtyPages) AddPage(offset int64, data []byte, isSequential bool, tsNs int64) (int, error) {
	return len(data), nil
}

// A copy counts against the quota and stops there, as writes do, whether the
// filer makes it or the mount.
func TestCopyFileRangeKeepsToTheQuota(t *testing.T) {
	const size = 8192
	originalCopy := performServerSideWholeFileCopy
	t.Cleanup(func() { performServerSideWholeFileCopy = originalCopy })
	for _, c := range []struct {
		name        string
		quota       int64
		offIn       uint64 // past 0, the filer cannot make the copy
		wantWritten uint32
		wantNext    fuse.Status
		refused     bool // by the filer
		usageRead   bool // while the filer copies
	}{
		{"by the filer", 2 * size, 0, size, fuse.OK, false, false},
		{"by the filer, past the quota", 4096, 0, 4096 + 1024, fuse.Status(syscall.ENOSPC), false, false},
		{"by the mount", 2 * size, 1024, size - 1024, fuse.OK, false, false},
		{"by the mount, past the quota", 4096, 1024, 4096 + 1024, fuse.Status(syscall.ENOSPC), false, false},
		{"refused by the filer", 2 * size, 0, size, fuse.OK, true, false},
		{"by the filer, usage read meanwhile", 2 * size, 0, size, fuse.OK, false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			wfs := newCopyRangeTestWFS()
			wfs.option.Quota = c.quota
			wfs.ResetUncommittedBytes()
			t.Cleanup(wfs.ResetUncommittedBytes)
			srcInode := wfs.inodeToPath.Lookup(util.FullPath("/src.txt"), 1, false, false, 0, true)
			dstInode := wfs.inodeToPath.Lookup(util.FullPath("/dst.txt"), 1, false, false, 0, true)
			srcHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
				Name:       "src.txt",
				Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: size, Inode: srcInode},
				Content:    bytes.Repeat([]byte{'s'}, size),
			}, 0, 0)
			dst := &filer_pb.Entry{
				Name:       "dst.txt",
				Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, Inode: dstInode},
			}
			dstHandle, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, dstInode, dst, 0, 0)
			t.Cleanup(dstHandle.dirtyPages.Destroy)
			dstHandle.dirtyPages.randomWriter = &acceptingDirtyPages{DirtyPages: dstHandle.dirtyPages.randomWriter}
			performServerSideWholeFileCopy = func(cancel <-chan struct{}, wfs *WFS, copyRequest wholeFileServerCopyRequest) (*filer_pb.Entry, entryVersion, serverSideWholeFileCopyOutcome, error) {
				if c.refused {
					return nil, entryVersion{}, serverSideWholeFileCopyNotCommitted, errors.New("refused")
				}
				if c.usageRead {
					wfs.ResetUncommittedBytes()
				}
				copied := proto.Clone(dst).(*filer_pb.Entry)
				copied.Attributes.FileSize = uint64(copyRequest.sourceSize)
				return copied, entryVersion{}, serverSideWholeFileCopyCommitted, nil
			}

			in := &fuse.CopyFileRangeIn{FhIn: uint64(srcHandle.fh), FhOut: uint64(dstHandle.fh), OffIn: c.offIn, Len: size}
			written, status := wfs.CopyFileRange(make(chan struct{}), in)
			if status != fuse.OK || written != c.wantWritten {
				t.Fatalf("CopyFileRange = %d, %v; want %d", written, status, c.wantWritten)
			}
			wantCounted := int64(written)
			if c.usageRead {
				wantCounted = 0
			}
			if counted := wfs.GetUncommittedBytes(); counted != wantCounted {
				t.Errorf("%d bytes counted against the quota, want %d", counted, wantCounted)
			}
			if _, status := wfs.CopyFileRange(make(chan struct{}), in); status != c.wantNext {
				t.Errorf("the next copy = %v, want %v", status, c.wantNext)
			}
		})
	}
}
