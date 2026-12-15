package csi

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

func testRecord(volumeID string) nodeRecord {
	return nodeRecord{VolumeID: volumeID, Transport: transportNVMe, Target: "nqn.2026-05.io.seaweedfs:" + volumeID,
		StagingPath: filepath.FromSlash("/staging/" + volumeID), ReplicationFactor: "3"}
}

func TestNodeStateStoreRoundTripAndRemove(t *testing.T) {
	st, err := newNodeStateStore(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, state, err := st.read("v1"); state != recordAbsent || err != nil {
		t.Fatalf("read before write: state=%v err=%v, want absent", state, err)
	}
	want := testRecord("v1")
	if err := st.write(want); err != nil {
		t.Fatal(err)
	}
	got, state, err := st.read("v1")
	if state != recordValid || err != nil || got != want {
		t.Fatalf("read: %+v state=%v err=%v, want %+v", got, state, err, want)
	}
	if err := st.remove("v1"); err != nil {
		t.Fatal(err)
	}
	if err := st.remove("v1"); err != nil {
		t.Fatalf("second remove: %v", err)
	}
	if _, state, _ := st.read("v1"); state != recordAbsent {
		t.Fatalf("read after remove: state=%v, want absent", state)
	}
}

func TestNodeStateStoreUnreadableOrMalformedRecordIsUnknown(t *testing.T) {
	st, err := newNodeStateStore(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	other := testRecord("v2")
	if err := st.write(other); err != nil {
		t.Fatal(err)
	}
	otherBytes, err := os.ReadFile(st.path("v2"))
	if err != nil {
		t.Fatal(err)
	}
	for name, setup := range map[string]func(p string) error{
		"empty":              func(p string) error { return os.WriteFile(p, nil, 0o600) },
		"not json":           func(p string) error { return os.WriteFile(p, []byte("3"), 0o600) },
		"volume id mismatch": func(p string) error { return os.WriteFile(p, otherBytes, 0o600) },
		"a directory":        func(p string) error { return os.Mkdir(p, 0o700) },
		"target transport": func(p string) error {
			return os.WriteFile(p, []byte(`{"volumeID":"v1","transport":"nvme","target":"iqn.x:v1","stagingPath":"/s"}`), 0o600)
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := st.path("v1")
			os.RemoveAll(p)
			if err := setup(p); err != nil {
				t.Fatal(err)
			}
			if _, state, err := st.read("v1"); state != recordUnknown || err == nil {
				t.Fatalf("state=%v err=%v, want unknown with an error", state, err)
			}
		})
	}
}

func TestNodeStateStoreWriteStoppedBeforeRenameKeepsThePreviousRecord(t *testing.T) {
	stateDir := privateDir(t)
	st, err := newNodeStateStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	old := testRecord("v1")
	if err := st.write(old); err != nil {
		t.Fatal(err)
	}
	crash := errors.New("stopped")
	st.afterTempWrite = func() error { return crash }
	changed := old
	changed.ReplicationFactor = "1"
	if err := st.write(changed); !errors.Is(err, crash) {
		t.Fatalf("write: %v", err)
	}
	if err := st.write(testRecord("v2")); !errors.Is(err, crash) {
		t.Fatalf("write: %v", err)
	}
	if got, state, err := st.read("v1"); state != recordValid || err != nil || got != old {
		t.Fatalf("after a stopped write: %+v state=%v err=%v, want the previous record", got, state, err)
	}
	if _, state, err := st.read("v2"); state != recordAbsent || err != nil {
		t.Fatalf("after a stopped first write: state=%v err=%v, want absent", state, err)
	}
	// The next start removes what the stopped writes left behind.
	if _, err := newNodeStateStore(stateDir); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Join(stateDir, "staged"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("state dir after restart holds %v, want the one record", names)
	}
}

func TestNodeStateStoreDirIsPrivate(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX modes")
	}
	stateDir := filepath.Join(t.TempDir(), "state")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := newNodeStateStore(stateDir); err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{stateDir, filepath.Join(stateDir, "staged")} {
		fi, err := os.Stat(d)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode().Perm() != 0o700 {
			t.Fatalf("%s mode %v, want 0700", d, fi.Mode().Perm())
		}
	}
}

func TestNodeStateStoreRefusesToWriteAMalformedRecord(t *testing.T) {
	st, err := newNodeStateStore(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	bad := testRecord("v1")
	bad.Target = "iqn.2026-05.example:v1"
	if err := st.write(bad); err == nil {
		t.Fatal("write of an NVMe record with an IQN target succeeded")
	}
}

func TestNodeStateStoreARecordOwnsItsStagingPath(t *testing.T) {
	st, err := newNodeStateStore(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	v1 := testRecord("v1")
	if err := st.write(v1); err != nil {
		t.Fatal(err)
	}
	v2 := testRecord("v2")
	v2.StagingPath = v1.StagingPath
	if err := st.write(v2); err == nil {
		t.Fatal("two records hold one staging path")
	}
	if owner, err := st.volumeAtStagingPath(v1.StagingPath); owner != "v1" || err != nil {
		t.Fatalf("owner=%q err=%v, want v1", owner, err)
	}
	if err := st.write(v1); err != nil {
		t.Fatalf("rewrite of the owner's record: %v", err)
	}
	if err := st.remove("v1"); err != nil {
		t.Fatal(err)
	}
	if err := st.write(v2); err != nil {
		t.Fatalf("path free after remove: %v", err)
	}
	if err := os.WriteFile(st.path("v3"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := st.volumeAtStagingPath("/staging/free"); err == nil {
		t.Fatal("an unreadable record was skipped when looking for a path's owner")
	}
	if _, err := st.volumeAtStagingPath(v2.StagingPath); err == nil {
		t.Fatal("an unreadable record after the path's owner was skipped")
	}
}

func TestNodeStateStoreComparesCleanStagingPaths(t *testing.T) {
	st, err := newNodeStateStore(privateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	v1 := testRecord("v1")
	v1.StagingPath = "/staging/v1/"
	if err := st.write(v1); err != nil {
		t.Fatal(err)
	}
	if owner, err := st.volumeAtStagingPath("/staging/v1"); owner != "v1" || err != nil {
		t.Fatalf("owner of /staging/v1: %q err=%v, want v1", owner, err)
	}
	v2 := testRecord("v2")
	v2.StagingPath = "/staging/x/../v1/."
	if err := st.write(v2); err == nil {
		t.Fatal("two records hold one staging path, spelled differently")
	}
}

// Opening the store makes the directories it created durable: it syncs their
// parents, so a crash after the first record cannot lose them.
func TestNodeStateStoreSyncsTheParentsOfTheDirectoriesItCreates(t *testing.T) {
	var synced []string
	orig := syncDirPath
	t.Cleanup(func() { syncDirPath = orig })
	syncDirPath = func(dir string) error { synced = append(synced, filepath.Clean(dir)); return nil }
	root := t.TempDir()
	stateDir := filepath.Join(root, "state")
	if _, err := newNodeStateStore(stateDir); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{root, stateDir} {
		if !slices.Contains(synced, want) {
			t.Fatalf("synced %v; want %s among them", synced, want)
		}
	}
}

// The state directory's parent is the provisioned root: every open syncs the
// chain from the root down, so a first open that stopped before its parent
// sync is completed by the next one.
func TestNodeStateStoreReopenSyncsTheParentChainAgain(t *testing.T) {
	orig := syncDirPath
	t.Cleanup(func() { syncDirPath = orig })
	root := t.TempDir()
	stateDir := filepath.Join(root, "state")
	syncDirPath = func(dir string) error {
		if filepath.Clean(dir) == root {
			return errors.New("io error")
		}
		return nil
	}
	if _, err := newNodeStateStore(stateDir); err == nil {
		t.Fatal("open succeeded although the parent sync failed")
	}
	var synced []string
	syncDirPath = func(dir string) error { synced = append(synced, filepath.Clean(dir)); return nil }
	if _, err := newNodeStateStore(stateDir); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{root, stateDir} {
		if !slices.Contains(synced, want) {
			t.Fatalf("reopen synced %v; want %s among them", synced, want)
		}
	}
}

// The provisioned root must exist: the store creates only the state
// directory and its staged directory, never the root's ancestors.
func TestNodeStateStoreRequiresAnExistingProvisionedRoot(t *testing.T) {
	root := t.TempDir()
	stateDir := filepath.Join(root, "missing", "state")
	if _, err := newNodeStateStore(stateDir); err == nil {
		t.Fatal("open succeeded under a missing provisioned root")
	}
	if _, err := os.Stat(filepath.Join(root, "missing")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the missing root was created (err=%v)", err)
	}
}

// An existing state directory or staged directory is accepted only as the
// plugin's own private directory: a symlink, a group- or other-writable state
// directory, or a staged directory with any group or other bit is refused.
// A state directory that is only readable by others (as a hostPath created by
// the kubelet, 0755) is tightened to 0700.
func TestNodeStateStoreRefusesAnExistingDirectoryThatIsNotPrivate(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX modes and symlinks")
	}
	for name, setup := range map[string]func(t *testing.T, stateDir string){
		"state dir 0777": func(t *testing.T, stateDir string) {
			mkdirMode(t, stateDir, 0o777)
		},
		"state dir a symlink": func(t *testing.T, stateDir string) {
			real := filepath.Join(filepath.Dir(stateDir), "elsewhere")
			mkdirMode(t, real, 0o700)
			if err := os.Symlink(real, stateDir); err != nil {
				t.Fatal(err)
			}
		},
		"staged 0755": func(t *testing.T, stateDir string) {
			mkdirMode(t, stateDir, 0o700)
			mkdirMode(t, filepath.Join(stateDir, "staged"), 0o755)
		},
		"staged a symlink": func(t *testing.T, stateDir string) {
			mkdirMode(t, stateDir, 0o700)
			real := filepath.Join(filepath.Dir(stateDir), "elsewhere")
			mkdirMode(t, real, 0o700)
			if err := os.Symlink(real, filepath.Join(stateDir, "staged")); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			stateDir := filepath.Join(t.TempDir(), "state")
			setup(t, stateDir)
			if _, err := newNodeStateStore(stateDir); err == nil {
				t.Fatalf("%s: open succeeded", name)
			}
		})
	}
}

// A state directory owned by another user is refused even when its mode is
// private.
func TestNodeStateStoreRefusesADirectoryOwnedByAnotherUser(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX owners")
	}
	if os.Geteuid() != 0 {
		// "/" is root's, so another user's here; forbid no mode bit so only
		// the owner can refuse it.
		if err := checkPrivateDir("/", 0); err == nil || !strings.Contains(err.Error(), "owned by uid") {
			t.Fatalf("checkPrivateDir(/) as uid %d: %v, want an owner refusal", os.Geteuid(), err)
		}
		return
	}
	stateDir := filepath.Join(t.TempDir(), "state")
	mkdirMode(t, stateDir, 0o700)
	if err := os.Chown(stateDir, 65534, 65534); err != nil {
		t.Fatal(err)
	}
	if _, err := newNodeStateStore(stateDir); err == nil || !strings.Contains(err.Error(), "owned by uid") {
		t.Fatalf("open of a state directory owned by uid 65534: %v, want an owner refusal", err)
	}
}

func mkdirMode(t *testing.T, dir string, mode os.FileMode) {
	t.Helper()
	if err := os.Mkdir(dir, mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, mode); err != nil {
		t.Fatal(err)
	}
}

// privateDir is a temporary directory the state store accepts as its own:
// t.TempDir follows the umask, which can leave it group-writable.
func privateDir(t *testing.T) string {
	t.Helper()
	d := t.TempDir()
	if err := os.Chmod(d, 0o700); err != nil {
		t.Fatal(err)
	}
	return d
}
