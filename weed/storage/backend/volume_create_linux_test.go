//go:build linux

package backend

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"unsafe"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"golang.org/x/sys/unix"

	"github.com/seaweedfs/seaweedfs/weed/stats"
)

func TestCreateVolumeFilePreallocateKeepsSize(t *testing.T) {
	dir := t.TempDir()
	const preallocate = 1 << 20

	probe, err := os.Create(filepath.Join(dir, "probe"))
	if err != nil {
		t.Fatalf("create probe: %v", err)
	}
	err = unix.Fallocate(int(probe.Fd()), unix.FALLOC_FL_KEEP_SIZE, 0, preallocate)
	probe.Close()
	if err != nil {
		t.Skipf("fallocate not supported in %s: %v", dir, err)
	}

	fileName := filepath.Join(dir, "1.dat")
	f, err := CreateVolumeFile(fileName, preallocate, 0)
	if err != nil {
		t.Fatalf("CreateVolumeFile: %v", err)
	}
	defer f.Close()

	size, _, err := f.GetStat()
	if err != nil {
		t.Fatalf("GetStat: %v", err)
	}
	if size != 0 {
		t.Errorf("file size = %d, want 0", size)
	}

	var st syscall.Stat_t
	if err := syscall.Stat(fileName, &st); err != nil {
		t.Fatalf("stat: %v", err)
	}
	if st.Blocks*512 < preallocate {
		t.Errorf("allocated %d bytes, want at least %d", st.Blocks*512, preallocate)
	}
}

func TestFsxattrLayout(t *testing.T) {
	if got := unsafe.Sizeof(fsxattr{}); got != 28 {
		t.Fatalf("sizeof(fsxattr) = %d, want 28", got)
	}
}

func TestCreateVolumeFileExtentSizeHint(t *testing.T) {
	dir := t.TempDir()
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		t.Fatal(err)
	}
	failures := stats.VolumeServerDatLayoutFailuresCounter.WithLabelValues(DatLayoutOpExtentHint)
	before := testutil.ToFloat64(failures)

	fileName := filepath.Join(dir, "1.dat")
	f, err := CreateVolumeFile(fileName, 0, 0)
	if err != nil {
		t.Fatalf("CreateVolumeFile: %v", err)
	}
	f.Close()
	if after := testutil.ToFloat64(failures); after != before {
		t.Fatalf("extent hint failures %v -> %v", before, after)
	}

	probe, err := os.Create(filepath.Join(dir, "probe"))
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	applied, err := setExtentSizeHint(probe)
	if err != nil {
		t.Fatalf("setExtentSizeHint: %v", err)
	}
	if st.Type != unix.XFS_SUPER_MAGIC {
		if applied {
			t.Fatalf("hint applied on filesystem 0x%x", st.Type)
		}
		return
	}
	var attr fsxattr
	if err := ioctlFsxattr(int(probe.Fd()), fsIocFsGetXattr, &attr); err != nil {
		t.Fatal(err)
	}
	if !applied || attr.xflags&fsXflagExtsize == 0 || attr.extsize != ExtentSizeHint {
		t.Fatalf("applied=%v xflags=0x%x extsize=%d", applied, attr.xflags, attr.extsize)
	}
}

func TestTrimPreallocationKeepsWrittenAndKeep(t *testing.T) {
	dir := t.TempDir()
	const mib = 1 << 20
	fileName := filepath.Join(dir, "1.cpd")
	f, err := CreateVolumeFile(fileName, 8*mib, 0)
	if err != nil {
		t.Fatalf("CreateVolumeFile: %v", err)
	}
	defer f.Close()
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err == nil && fs.Type == unix.XFS_SUPER_MAGIC {
		t.Skip("the XFS extent size hint rounds allocation")
	}
	allocated := func() int64 {
		var st syscall.Stat_t
		if err := syscall.Stat(fileName, &st); err != nil {
			t.Fatalf("stat: %v", err)
		}
		return st.Blocks * 512
	}
	if allocated() < 8*mib {
		t.Skipf("fallocate not supported in %s", dir)
	}
	if _, err := f.WriteAt(make([]byte, mib), 0); err != nil {
		t.Fatalf("write: %v", err)
	}

	TrimPreallocation(f, 3*mib, 8*mib)
	if got := allocated(); got < 3*mib || got > 4*mib {
		t.Errorf("after trim keeping 3 MiB: allocated %d", got)
	}
	TrimPreallocation(f, 0, 8*mib)
	if got := allocated(); got < mib || got > 2*mib {
		t.Errorf("after trim keeping nothing: allocated %d", got)
	}
	if size, _, _ := f.GetStat(); size != mib {
		t.Errorf("size = %d, want %d", size, mib)
	}
}
