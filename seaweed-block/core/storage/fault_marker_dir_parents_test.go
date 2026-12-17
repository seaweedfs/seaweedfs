package storage

// A marker directory created with missing ancestors: every directory entry
// the creation adds is made durable in its parent before a store uses the
// directory. Otherwise a crash can drop the new path, and with it a fault
// record synced inside it, so the next open recreates an empty directory and
// misses the refusal.

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
)

func TestPrepareFaultMarkerDirSyncsTheParentOfEveryNewDirectory(t *testing.T) {
	root := t.TempDir()
	markerDir := filepath.Join(root, "a", "b", "c")
	var mu sync.Mutex
	synced := map[string]bool{}
	old := markerDirSync
	markerDirSync = func(dir string) error {
		mu.Lock()
		synced[filepath.Clean(dir)] = true
		mu.Unlock()
		return old(dir)
	}
	t.Cleanup(func() { markerDirSync = old })
	if _, err := prepareFaultMarkerDir(markerDir); err != nil {
		t.Fatal(err)
	}
	// a, b and c are new: their entries live in root, a and b; c itself holds
	// the probe.
	for _, dir := range []string{root, filepath.Join(root, "a"), filepath.Join(root, "a", "b"), markerDir} {
		if !synced[filepath.Clean(dir)] {
			t.Errorf("directory %s was not synced after the marker path was created", dir)
		}
	}
}

// ancestorsOf lists dir and every ancestor up to the filesystem root.
func ancestorsOf(dir string) []string {
	var out []string
	for d := filepath.Clean(dir); ; {
		out = append(out, d)
		p := filepath.Dir(d)
		if p == d {
			return out
		}
		d = p
	}
}

// A retry after a crash between MkdirAll and the parent syncs finds the
// whole path existing. It must still sync every ancestor up to the root:
// whether this attempt created an entry or an earlier one did, nothing
// proves the entry durable, so the marker directory is not used before.
func TestPrepareFaultMarkerDirRetrySyncsEveryAncestorEvenIfTheyExist(t *testing.T) {
	markerDir := filepath.Join(t.TempDir(), "a", "b", "c")
	if err := os.MkdirAll(markerDir, 0o700); err != nil { // the interrupted attempt's MkdirAll
		t.Fatal(err)
	}
	var mu sync.Mutex
	synced := map[string]bool{}
	old := markerDirSync
	markerDirSync = func(dir string) error {
		mu.Lock()
		synced[filepath.Clean(dir)] = true
		mu.Unlock()
		return old(dir)
	}
	t.Cleanup(func() { markerDirSync = old })
	if _, err := prepareFaultMarkerDir(markerDir); err != nil {
		t.Fatal(err)
	}
	for _, dir := range ancestorsOf(markerDir) {
		if !synced[dir] {
			t.Errorf("the retry did not sync %s (an ancestor of the marker directory)", dir)
		}
	}
}

// A failed ancestor sync refuses the marker directory.
func TestPrepareFaultMarkerDirRefusesWhenAnAncestorSyncFails(t *testing.T) {
	markerDir := filepath.Join(t.TempDir(), "m")
	parent := filepath.Dir(markerDir)
	old := markerDirSync
	markerDirSync = func(dir string) error {
		if filepath.Clean(dir) == filepath.Clean(parent) {
			return errors.New("injected: ancestor sync failed")
		}
		return old(dir)
	}
	t.Cleanup(func() { markerDirSync = old })
	if _, err := prepareFaultMarkerDir(markerDir); !errors.Is(err, ErrFaultMarkerDirUnwritable) {
		t.Fatalf("a failed ancestor sync: %v; want ErrFaultMarkerDirUnwritable", err)
	}
}

func recordMarkerSyncs(t *testing.T) func() map[string]bool {
	t.Helper()
	var mu sync.Mutex
	synced := map[string]bool{}
	old := markerDirSync
	markerDirSync = func(dir string) error {
		mu.Lock()
		synced[filepath.Clean(dir)] = true
		mu.Unlock()
		return old(dir)
	}
	t.Cleanup(func() { markerDirSync = old })
	return func() map[string]bool {
		mu.Lock()
		defer mu.Unlock()
		out := map[string]bool{}
		for k, v := range synced {
			out[k] = v
		}
		return out
	}
}

// A RELATIVE marker path is synced up to the filesystem root, not only up to
// the current directory.
func TestPrepareFaultMarkerDirRelativePathSyncsTheAbsoluteAncestry(t *testing.T) {
	base := t.TempDir()
	t.Chdir(base)
	got := recordMarkerSyncs(t)
	if _, err := prepareFaultMarkerDir(filepath.Join("rel", "m")); err != nil {
		t.Fatal(err)
	}
	abs, err := filepath.Abs(filepath.Join("rel", "m"))
	if err != nil {
		t.Fatal(err)
	}
	synced := got()
	for _, dir := range ancestorsOf(abs) {
		if !synced[dir] {
			t.Errorf("relative marker path: %s (an ancestor of %s) was not synced", dir, abs)
		}
	}
}

// A marker path through a symlink: the target's real ancestry is synced (the
// directory entries that actually hold the marker directory), as well as the
// link's own.
func TestPrepareFaultMarkerDirThroughASymlinkSyncsTheResolvedAncestry(t *testing.T) {
	base := t.TempDir()
	real := filepath.Join(base, "real", "deep")
	if err := os.MkdirAll(real, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Skipf("symlinks unavailable here: %v", err)
	}
	got := recordMarkerSyncs(t)
	markerDir := filepath.Join(link, "m")
	if _, err := prepareFaultMarkerDir(markerDir); err != nil {
		t.Fatal(err)
	}
	resolved, err := filepath.EvalSymlinks(markerDir)
	if err != nil {
		t.Fatal(err)
	}
	synced := got()
	// The resolved chain (the directories that hold the marker directory),
	// and the parent of the link's own entry.
	for _, dir := range append(ancestorsOf(resolved), base) {
		if !synced[dir] {
			t.Errorf("symlinked marker path: %s was not synced (resolved %s)", dir, resolved)
		}
	}
}

// linkChainForTest builds a/link -> b/gateway/next -> c/markers under base
// and returns the marker directory as configured (through a/link).
func linkChainForTest(t *testing.T, base string) string {
	t.Helper()
	for _, d := range []string{filepath.Join(base, "a"), filepath.Join(base, "b", "gateway"), filepath.Join(base, "c", "markers")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(base, "c", "markers"), filepath.Join(base, "b", "gateway", "next")); err != nil {
		t.Skipf("symlinks unavailable here: %v", err)
	}
	if err := os.Symlink(filepath.Join(base, "b", "gateway", "next"), filepath.Join(base, "a", "link")); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(base, "a", "link")
}

// A chain of links (a/link -> b/gateway/next -> c/markers): the parent of
// every traversed entry is synced (b/gateway, the second link's parent,
// included), a sync failure there refuses, and the store PINS the resolved
// marker path: after the intermediate link is redirected, a fault's marker
// still lands in the directory resolved at open, not down the new alias.
func TestPrepareFaultMarkerDirThroughMultipleSymlinksPinsOrSyncsAllAncestors(t *testing.T) {
	base := t.TempDir()
	configured := linkChainForTest(t, base)
	got := recordMarkerSyncs(t)
	resolved, err := prepareFaultMarkerDir(configured)
	if err != nil {
		t.Fatal(err)
	}
	if want, _ := filepath.EvalSymlinks(filepath.Join(base, "c", "markers")); resolved != want {
		t.Fatalf("resolved marker path %s; want %s", resolved, want)
	}
	synced := got()
	for _, dir := range []string{base, filepath.Join(base, "a"), filepath.Join(base, "b"), filepath.Join(base, "b", "gateway"),
		filepath.Join(base, "c"), filepath.Join(base, "c", "markers")} {
		if !synced[filepath.Clean(dir)] {
			t.Errorf("link chain: %s (the parent of a traversed entry, or the marker directory) was not synced", dir)
		}
	}

	// A sync failure at b/gateway (the second link's parent) refuses.
	old := markerDirSync
	markerDirSync = func(dir string) error {
		if filepath.Clean(dir) == filepath.Join(base, "b", "gateway") {
			return errors.New("injected: sync of b/gateway failed")
		}
		return old(dir)
	}
	if _, err := prepareFaultMarkerDir(configured); !errors.Is(err, ErrFaultMarkerDirUnwritable) {
		markerDirSync = old
		t.Fatalf("a failed sync at b/gateway: %v; want ErrFaultMarkerDirUnwritable", err)
	}
	markerDirSync = old

	// The store pins the resolved path: redirect the intermediate link after
	// the open, fault the store, and the marker is in the pinned directory.
	path := filepath.Join(t.TempDir(), "store.bin")
	st, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{WMode: WModeStrict, FaultMarkerDir: configured})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	st.DisableAutoFlushForRecoveryTest()
	elsewhere := filepath.Join(base, "c", "elsewhere")
	if err := os.MkdirAll(elsewhere, 0o700); err != nil {
		t.Fatal(err)
	}
	next := filepath.Join(base, "b", "gateway", "next")
	if err := os.Remove(next); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(elsewhere, next); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Write(0, makeBlock(4096, 0x68)); err != nil {
		t.Fatal(err)
	}
	st.syncWALFile = func() error { return syscall.EIO }
	if _, err := st.Sync(); err == nil {
		t.Fatal("the faulting Sync succeeded")
	}
	if _, err := os.Stat(FaultMarkerPath(resolved, path)); err != nil {
		t.Fatalf("the marker is not in the pinned resolved directory %s: %v", resolved, err)
	}
	if _, err := os.Stat(FaultMarkerPath(elsewhere, path)); err == nil {
		t.Fatal("the marker went down the redirected alias, not the pinned path")
	}
}
