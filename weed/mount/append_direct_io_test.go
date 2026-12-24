package mount

import (
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
)

func TestAppendsBypassThePageCache(t *testing.T) {
	const appending = syscall.O_WRONLY | syscall.O_APPEND
	for _, tt := range []struct {
		name   string
		option Option
		flags  uint32
		want   uint32
	}{
		{"append", Option{AppendDirectIO: true}, appending, fuse.FOPEN_DIRECT_IO},
		{"read and append", Option{AppendDirectIO: true}, syscall.O_RDWR | syscall.O_APPEND, fuse.FOPEN_DIRECT_IO},
		{"write", Option{AppendDirectIO: true}, syscall.O_WRONLY, 0},
		{"read", Option{AppendDirectIO: true}, syscall.O_RDONLY | syscall.O_APPEND, 0},
		{"synchronous append", Option{AppendDirectIO: true}, appending | syscall.O_SYNC, fuse.FOPEN_DIRECT_IO},
		{"off", Option{}, appending, 0},
		{"single writer", Option{AppendDirectIO: true, WritebackCache: true}, appending, 0},
		{"macOS", Option{AppendDirectIO: true, IsMacOs: true}, appending, 0},
	} {
		wfs := newAccessReportTestWFS(t, newAccessReportTestFiler(nil))
		wfs.option.AppendDirectIO, wfs.option.WritebackCache, wfs.option.IsMacOs = tt.option.AppendDirectIO, tt.option.WritebackCache, tt.option.IsMacOs
		inode := wfs.inodeToPath.Lookup("/dir/a", time.Now().Unix(), false, false, 0, true)
		dir := wfs.inodeToPath.Lookup("/dir", time.Now().Unix(), true, false, 0, true)

		opened := &fuse.OpenOut{}
		if code := wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: inode}, Flags: tt.flags}, opened); code != fuse.OK {
			t.Fatalf("%s: open: %v", tt.name, code)
		}
		wfs.fhMap.ReleaseByHandle(FileHandleId(opened.Fh))
		if got := opened.OpenFlags & fuse.FOPEN_DIRECT_IO; got != tt.want {
			t.Errorf("%s: open flags %x, want %x", tt.name, got, tt.want)
		}
		// The shell's >> and most loggers create the file they append to: "a"
		// exists already, "new" does not.
		for _, name := range []string{"a", "new"} {
			created := &fuse.CreateOut{}
			if code := wfs.Create(nil, &fuse.CreateIn{InHeader: fuse.InHeader{NodeId: dir}, Flags: tt.flags | syscall.O_CREAT}, name, created); code != fuse.OK {
				t.Fatalf("%s: create %s: %v", tt.name, name, code)
			}
			wfs.fhMap.ReleaseByHandle(FileHandleId(created.Fh))
			if got := created.OpenFlags & fuse.FOPEN_DIRECT_IO; got != tt.want {
				t.Errorf("%s: create %s flags %x, want %x", tt.name, name, got, tt.want)
			}
		}
	}
}

// The kernel sends an append with the end it knows, which another mount's
// record may have moved. The record goes to the end of the file.
func TestDirectAppendGoesToTheEnd(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	wfs.option.AppendDirectIO = true
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v", got)
	}
	wantFileOfThreeRecords(t, fh, fake)

	const record = "later\n"
	in := &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(fh.fh), Flags: syscall.O_WRONLY | syscall.O_APPEND,
		Offset: uint64(len(firstRecord)), Size: uint32(len(record))}
	if n, code := wfs.Write(nil, in, []byte(record)); code != fuse.OK || int(n) != len(record) {
		t.Fatalf("write = %d %v", n, code)
	}
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v", got)
	}
	before := len(firstRecord) + len(peerRecord) + len(ownRecord)
	stored := fake.entry()
	if got, want := stored.Attributes.FileSize, uint64(before+len(record)); got != want || len(stored.Chunks) != 4 {
		t.Fatalf("stored %d bytes in %d chunks, want %d in 4", got, len(stored.Chunks), want)
	}
	if last := stored.Chunks[3]; last.Offset != int64(before) || int(last.Size) != len(record) {
		t.Fatalf("the record is at %d, %d bytes: %s", last.Offset, last.Size, strings.TrimSpace(record))
	}
}

// The kernel does not sync a direct write that asks for it, so Write stores
// the record before replying, at the end of the file.
func TestSynchronousDirectAppendIsStored(t *testing.T) {
	wfs, fh, fake := newAppendFlush(t, true)
	wfs.option.AppendDirectIO = true
	if got := flushAppendHandle(wfs, fh); got != fuse.OK {
		t.Fatalf("close = %v", got)
	}

	const record = "synced\n"
	// RWF_SYNC on an open without O_SYNC.
	in := &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(fh.fh), Flags: syscall.O_WRONLY | syscall.O_APPEND | syscall.O_SYNC,
		Offset: uint64(len(firstRecord)), Size: uint32(len(record))}
	if n, code := wfs.Write(nil, in, []byte(record)); code != fuse.OK || int(n) != len(record) {
		t.Fatalf("write = %d %v", n, code)
	}
	before := len(firstRecord) + len(peerRecord) + len(ownRecord)
	stored := fake.entry()
	if got, want := stored.Attributes.FileSize, uint64(before+len(record)); got != want || len(stored.Chunks) != 4 {
		t.Fatalf("stored %d bytes in %d chunks, want %d in 4", got, len(stored.Chunks), want)
	}
	if last := stored.Chunks[3]; last.Offset != int64(before) || int(last.Size) != len(record) {
		t.Fatalf("the record is at %d, %d bytes", last.Offset, last.Size)
	}
}

// The kernel syncs a cached write once all of its requests are in, and syncing
// each one would publish a record it split in pieces. An open a handover
// brought may be direct, as the mount before opened it, so its write is synced.
// An open of this mount joining that handle is cached and left to the kernel.
func TestSynchronousAppendWithoutTheOption(t *testing.T) {
	for _, tc := range []struct {
		name               string
		takenOver, ownOpen bool
	}{
		{"own open", false, false},
		{"open a handover brought", true, false},
		{"own open on a handle a handover brought", true, true},
	} {
		wfs, fh, fake := newAppendFlush(t, true)
		if got := flushAppendHandle(wfs, fh); got != fuse.OK {
			t.Fatalf("%s: close = %v", tc.name, got)
		}
		if tc.takenOver {
			fh.takenOver = map[FileHandleId]bool{fh.fh: true}
		}
		openFh := fh.fh
		if tc.ownOpen {
			var joined bool
			_, openFh, joined, _ = wfs.fhMap.AcquireFileHandle(wfs, fh.inode, appendBaseEntry(), 4000, 0, true)
			if !joined {
				t.Fatalf("%s: the open did not join the handle", tc.name)
			}
			t.Cleanup(func() { wfs.ReleaseHandle(openFh) })
		}

		const record = "synced\n"
		before := len(firstRecord) + len(peerRecord) + len(ownRecord)
		in := &fuse.WriteIn{InHeader: fuse.InHeader{NodeId: fh.inode}, Fh: uint64(openFh), Flags: syscall.O_WRONLY | syscall.O_APPEND | syscall.O_SYNC,
			Offset: uint64(before), Size: uint32(len(record))}
		if n, code := wfs.Write(nil, in, []byte(record)); code != fuse.OK || int(n) != len(record) {
			t.Fatalf("%s: write = %d %v", tc.name, n, code)
		}
		want := uint64(before)
		if tc.takenOver && !tc.ownOpen {
			want += uint64(len(record))
		}
		if got := fake.entry().Attributes.FileSize; got != want {
			t.Fatalf("%s: stored %d bytes before the reply, want %d", tc.name, got, want)
		}
	}
}
