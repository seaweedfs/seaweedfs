package mount

import (
	"testing"
)

// A handle whose last open closed with a deferred flush stays in the map while
// the drain runs so rename/unlink can find it. A new open must NOT attach to it:
// the fh id it would mint is dropped by RemoveFileHandle, leaving kernel reads
// to fail with ENOENT — which the kernel reports to read() as EIO.
func TestAcquireFileHandleRefusesDrainingHandle(t *testing.T) {
	wfs := &WFS{option: &Option{}}
	fhMap := NewFileHandleToInode()
	inode := uint64(12345)

	fh, _, existed, draining := fhMap.AcquireFileHandle(wfs, inode, nil, 0, 0)
	if existed || draining || fh == nil {
		t.Fatalf("first acquire: fh=%v existed=%v draining=%v", fh, existed, draining)
	}
	fh.asyncFlushPending.Store(true)

	// Last release with a deferred flush keeps the draining handle in the map.
	released := fhMap.ReleaseByHandle(fh.fh)
	if released != fh {
		t.Fatalf("ReleaseByHandle returned %v, want the draining handle", released)
	}
	if _, found := fhMap.FindFileHandle(inode); !found {
		t.Fatal("draining handle should stay in the map for rename/unlink")
	}

	// A new open must not resurrect the draining handle.
	fh2, openFh, existed, draining := fhMap.AcquireFileHandle(wfs, inode, nil, 0, 0)
	if !draining || fh2 != nil {
		t.Fatalf("acquire during drain: fh=%v openFh=%v existed=%v draining=%v, want draining", fh2, openFh, existed, draining)
	}

	// After the drain removes the handle, the next acquire creates a fresh one.
	fhMap.RemoveFileHandle(fh.fh, inode)
	fh3, _, existed, draining := fhMap.AcquireFileHandle(wfs, inode, nil, 0, 0)
	if draining || existed || fh3 == nil || fh3 == fh {
		t.Fatalf("acquire after drain: fh=%v existed=%v draining=%v, want fresh handle", fh3, existed, draining)
	}
}

// A handle is found by the name a rename brought its file to until the next
// rename, and as long as it is in the map.
func TestFindRenamedTo(t *testing.T) {
	wfs := &WFS{option: &Option{}}
	for _, draining := range []bool{false, true} {
		fhMap := NewFileHandleToInode()
		fh, _, _, _ := fhMap.AcquireFileHandle(wfs, 7, nil, 0, 0)
		fhMap.SetRenamedTo("/a", fh, 1, nil)
		fhMap.SetRenamedTo("/b", fh, 2, nil)
		if a, b := fhMap.FindRenamedTo("/a"), fhMap.FindRenamedTo("/b"); a != nil || b != fh {
			t.Errorf("renamed to /a, then to /b: %v and %v", a, b)
		}
		fh.asyncFlushPending.Store(draining)
		fhMap.ReleaseByHandle(fh.fh)
		if found := fhMap.FindRenamedTo("/b"); (found == fh) != draining {
			t.Errorf("released, draining %v: %v", draining, found)
		}
		fhMap.RemoveFileHandle(fh.fh, fh.inode)
		if found := fhMap.FindRenamedTo("/b"); found != nil {
			t.Errorf("removed, draining %v: %v", draining, found)
		}
		fhMap.SetRenamedTo("/c", fh, 3, nil)
		if found := fhMap.FindRenamedTo("/c"); found != nil {
			t.Errorf("renamed after its end: %v", found)
		}
	}
	// Of two files renamed to one name, the later rename's keeps it.
	fhMap := NewFileHandleToInode()
	first, _, _, _ := fhMap.AcquireFileHandle(wfs, 7, nil, 0, 0)
	second, _, _, _ := fhMap.AcquireFileHandle(wfs, 8, nil, 0, 0)
	if !fhMap.SetRenamedTo("/a", first, 2, nil) || fhMap.SetRenamedTo("/a", second, 1, nil) || fhMap.FindRenamedTo("/a") != first {
		t.Errorf("an earlier rename took the name: %p, want %p", fhMap.FindRenamedTo("/a"), first)
	}
	if !fhMap.SetRenamedTo("/a", second, 3, nil) || fhMap.FindRenamedTo("/a") != second {
		t.Errorf("a later rename did not take the name: %p, want %p", fhMap.FindRenamedTo("/a"), second)
	}
}
