package page_writer

import (
	"bytes"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func discardSave(reader io.Reader, offset int64, size int64, modifiedTsNs int64, cleanupFn func()) {
	io.Copy(io.Discard, reader)
}

// A read must fail when it overlaps dirty bytes in the swap file that cannot
// be read back, and only then: a range that holds no dirty bytes, or bytes the
// swap file still has, reads as before.
func TestMaybeReadDataAtFailsWhenSwapFileCannotBeRead(t *testing.T) {
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(1), 1024, discardSave, 16, t.TempDir(), nil)
	defer up.Shutdown()
	// Not sequential: the chunk goes to the swap file, slot 1 = [1024, 2048).
	if _, err := up.SaveDataAt([]byte("head"), 0, false, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := up.SaveDataAt([]byte("tail"), 600, false, 2); err != nil {
		t.Fatal(err)
	}

	p := make([]byte, 1024)
	if maxStop, err := up.MaybeReadDataAt(p, 0, 0); err != nil || maxStop != 604 || string(p[:4]) != "head" || string(p[600:604]) != "tail" {
		t.Fatalf("healthy read = %d, %v, %q ... %q; want 604, nil, head ... tail", maxStop, err, p[:4], p[600:604])
	}

	// The swap file is cut inside the second interval.
	if err := up.swapFile.file.Truncate(1024 + 602); err != nil {
		t.Fatal(err)
	}

	p = make([]byte, 4)
	if maxStop, err := up.MaybeReadDataAt(p, 0, 0); err != nil || maxStop != 4 || string(p) != "head" {
		t.Errorf("read of the interval the swap file still holds = %d, %v, %q; want 4, nil, head", maxStop, err, p)
	}
	p = make([]byte, 100)
	if maxStop, err := up.MaybeReadDataAt(p, 100, 0); err != nil || maxStop != 0 || !bytes.Equal(p, make([]byte, 100)) {
		t.Errorf("read of a range without dirty bytes = %d, %v; want 0, nil and p untouched", maxStop, err)
	}
	for _, tc := range []struct {
		name string
		off  int64
		size int
	}{
		{"exactly the lost interval", 600, 4},
		{"part of the lost interval", 602, 1},
		{"a range spanning both intervals", 0, 1024},
	} {
		p = make([]byte, tc.size)
		_, err := up.MaybeReadDataAt(p, tc.off, 0)
		if !errors.Is(err, ErrDirtyDataUnreadable) || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("%s: err = %v; want ErrDirtyDataUnreadable wrapping io.ErrUnexpectedEOF", tc.name, err)
		}
	}
}

// A closed swap file fails the read with the file's own error.
func TestMaybeReadDataAtFailsWhenSwapFileIsClosed(t *testing.T) {
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(1), 1024, discardSave, 16, t.TempDir(), nil)
	defer up.Shutdown()
	if _, err := up.SaveDataAt([]byte("data"), 0, false, 1); err != nil {
		t.Fatal(err)
	}
	if err := up.swapFile.file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := up.MaybeReadDataAt(make([]byte, 4), 0, 0); !errors.Is(err, ErrDirtyDataUnreadable) || !errors.Is(err, os.ErrClosed) {
		t.Fatalf("err = %v; want ErrDirtyDataUnreadable wrapping os.ErrClosed", err)
	}
}

// A chunk sealed for upload stays readable until its readers leave. A reader
// holds the chunk here, so it is still indexed after its upload finished; a
// failure reading it back fails the read like one of a writable chunk.
func TestMaybeReadDataAtFailsForSealedSwapChunk(t *testing.T) {
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(1), 1024, discardSave, 16, t.TempDir(), nil)
	defer up.Shutdown()
	if _, err := up.SaveDataAt([]byte("data"), 0, false, 1); err != nil {
		t.Fatal(err)
	}
	up.LockForRead(0, 1024)
	defer up.UnlockForRead(0, 1024)
	up.FlushAll()

	up.chunksLock.Lock()
	_, sealed := up.sealedChunks[0]
	_, writable := up.writableChunks[0]
	up.chunksLock.Unlock()
	if !sealed || writable {
		t.Fatalf("chunk 0 sealed = %v, writable = %v; want sealed only", sealed, writable)
	}
	p := make([]byte, 4)
	if maxStop, err := up.MaybeReadDataAt(p, 0, 0); err != nil || maxStop != 4 || string(p) != "data" {
		t.Fatalf("healthy read of the sealed chunk = %d, %v, %q", maxStop, err, p)
	}
	if err := up.swapFile.file.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if _, err := up.MaybeReadDataAt(make([]byte, 4), 0, 0); !errors.Is(err, ErrDirtyDataUnreadable) {
		t.Fatalf("err = %v; want ErrDirtyDataUnreadable", err)
	}
}
