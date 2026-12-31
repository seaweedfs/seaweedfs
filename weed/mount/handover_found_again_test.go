//go:build !freebsd && !windows

package mount

import (
	"bytes"
	"testing"
)

// handOverInodes has the mount go on with the inode table that a new process gets.
func (m *movedDirTest) handOverInodes() {
	m.Helper()
	from, to := newHandoverWFS(m.T), newHandoverWFS(m.T)
	from.inodeToPath, to.inodeToPath = m.wfs.inodeToPath, NewInodeToPath("/", 0)
	if err := to.ImportHandoverState(bytes.NewReader(exportToBytes(m.T, from))); err != nil {
		m.Fatal(err)
	}
	m.wfs.inodeToPath = to.inodeToPath
	m.wfs.metaCache.SetDropListingFn(m.wfs.inodeToPath.InvalidateChildrenCache)
	m.wfs.metaCache.SetUncacheFn(m.wfs.inodeToPath.UncacheChildren)
	m.wfs.inodeToPath.onDirectoryFound = m.wfs.foundDirAgain
}

// The new process knows what the kernel has by another inode than it is stored with.
func TestFoundAgainWithAnotherNumberAfterAHandover(t *testing.T) {
	for name, isDirectory := range map[string]bool{"a file": false, "a directory": true} {
		t.Run(name, foundAgainTest{before: takeNumber, first: lookUpFirst, between: (*movedDirTest).handOverInodes, then: lookUpFirst, isDirectory: isDirectory}.run)
	}
}
