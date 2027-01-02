package csi

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// mountsAtTarget is a target path with a volume mounted on it, once or twice.
// An unmount takes the upper mount away; the volume's files are seen there
// until the last one is gone.
type mountsAtTarget struct {
	MountUtil
	files  string
	mounts int
	late   bool // the first check comes just before the mount
}

func (m *mountsAtTarget) IsMounted(context.Context, string) (bool, error) {
	if m.late {
		m.late = false
		return false, nil
	}
	return m.mounts > 0, nil
}

func (m *mountsAtTarget) Unmount(context.Context, string) error {
	if m.mounts--; m.mounts > 0 {
		return nil
	}
	return os.RemoveAll(m.files)
}

// An unpublish checks the pod's path, takes one mount away and removes the path.
// A volume can still be mounted there then. The unpublish must not clear the
// path: what is there is the volume.
func TestUnpublishDeletesNoFileOfAVolumeThatIsStillMounted(t *testing.T) {
	for _, tc := range []struct {
		name  string
		mount mountsAtTarget
	}{
		{"mounted twice", mountsAtTarget{mounts: 2}},
		{"mounted just after the check", mountsAtTarget{mounts: 1, late: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := filepath.Join(t.TempDir(), "mount")
			files := filepath.Join(target, "db")
			if err := os.MkdirAll(files, 0o755); err != nil {
				t.Fatal(err)
			}
			table := filepath.Join(files, "table")
			if err := os.WriteFile(table, []byte("rows"), 0o600); err != nil {
				t.Fatal(err)
			}
			ns := newTestNode(newMockISCSIUtil(), newMockMountUtil())
			tc.mount.MountUtil, tc.mount.files = ns.mountUtil, files
			ns.mountUtil = &tc.mount
			unpublish := func() error {
				_, err := ns.NodeUnpublishVolume(context.Background(), &csipb.NodeUnpublishVolumeRequest{VolumeId: "v1", TargetPath: target})
				return err
			}

			err := unpublish()
			if _, statErr := os.Stat(table); statErr != nil {
				t.Fatalf("the unpublish deleted a file of the volume: %v", statErr)
			}
			if status.Code(err) != codes.Internal {
				t.Fatalf("unpublish that leaves the volume mounted: %v, want Internal, so that it is called again", err)
			}
			for _, call := range []string{"the call that takes the last mount away", "a call with nothing left to do"} {
				if err := unpublish(); err != nil {
					t.Fatalf("%s: %v", call, err)
				}
				if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("%s: the target path is still there: %v", call, err)
				}
			}
		})
	}
}

// Something else than a directory at the target path is not the mount's: the
// unpublish leaves it there and says so.
func TestUnpublishDeletesNoFileAtTheTargetPath(t *testing.T) {
	for _, kind := range []string{"file", "link to a directory"} {
		t.Run(kind, func(t *testing.T) {
			target := filepath.Join(t.TempDir(), "mount")
			table, err := target, error(nil)
			if kind != "file" {
				dir := t.TempDir()
				table, err = filepath.Join(dir, "table"), os.Symlink(dir, target)
			}
			if err != nil && runtime.GOOS == "windows" {
				t.Skipf("no right to make a link: %v", err)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(table, []byte("rows"), 0o600); err != nil {
				t.Fatal(err)
			}
			ns := newTestNode(newMockISCSIUtil(), newMockMountUtil())
			_, err = ns.NodeUnpublishVolume(context.Background(), &csipb.NodeUnpublishVolumeRequest{VolumeId: "v1", TargetPath: target})
			if _, statErr := os.Lstat(target); statErr != nil {
				t.Fatalf("the unpublish deleted the %s: %v", kind, statErr)
			}
			if rows, readErr := os.ReadFile(table); readErr != nil || string(rows) != "rows" {
				t.Fatalf("the bytes after the unpublish: %q, %v", rows, readErr)
			}
			if status.Code(err) != codes.Internal {
				t.Fatalf("unpublish: %v, want Internal", err)
			}
		})
	}
}
