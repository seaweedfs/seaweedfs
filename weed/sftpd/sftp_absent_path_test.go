package sftpd

import (
	"context"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A rule that names a file holds before the file exists: a handle opened while
// the name is free would otherwise replace what its owner stores there later.
func TestAbsentNameKeepsItsOwnRule(t *testing.T) {
	rw := newRWTest(t, PermRead, PermWrite, PermList)
	rw.fs.user.Permissions["/buckets/b/prices.csv"] = []string{PermRead}
	rw.fs.user.Permissions["/buckets/b/open.csv"] = []string{PermRead, PermWrite}

	for _, flags := range []int{os.O_WRONLY | os.O_CREATE | os.O_TRUNC, os.O_RDWR | os.O_CREATE, os.O_WRONLY | os.O_CREATE | os.O_EXCL} {
		if f, err := rw.client.OpenFile("/b/prices.csv", flags); !errors.Is(err, os.ErrPermission) {
			t.Errorf("open of an absent read-only name with flags %#x = %v, want permission denied", flags, err)
			if err == nil {
				_ = f.Close()
			}
		}
	}
	if err := rw.client.Mkdir("/b/prices.csv"); !errors.Is(err, os.ErrPermission) {
		t.Errorf("mkdir of an absent read-only name = %v, want permission denied", err)
	}
	if e := rw.entry("/buckets/b/prices.csv"); e != nil {
		t.Errorf("the read-only name was created: %v", e)
	}
	if _, err := rw.client.Open("/b/prices.csv"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("read of an absent readable name = %v, want not exist", err)
	}

	for _, name := range []string{"/b/open.csv", "/b/other.csv"} {
		f, err := rw.client.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
		if err != nil {
			t.Errorf("open of the absent writable %s: %v", name, err)
			continue
		}
		if err := f.Close(); err != nil {
			t.Errorf("close %s: %v", name, err)
		}
	}
	if err := rw.client.Mkdir("/b/dir"); err != nil {
		t.Errorf("mkdir of a name without its own rule: %v", err)
	}
}

// mkdir of a taken name still says so when the name's own rule is read-only.
func TestMakeDirExistingReadOnlyName(t *testing.T) {
	rw := newRWTest(t, PermRead, PermWrite, PermList)
	rw.fs.user.Permissions["/buckets/b/rw.txt"] = []string{PermRead}
	if err := rw.fs.makeDir("/buckets/b/rw.txt"); !errors.Is(err, os.ErrExist) {
		t.Errorf("mkdir of an existing read-only name = %v, want exists", err)
	}
}

// A file created right after the permission check found nothing is judged by
// its own permissions: to list its folder does not allow reading it.
func TestFileCreatedDuringPermissionCheck(t *testing.T) {
	for _, c := range []struct {
		name string
		do   func(rw *rwTest) error
	}{
		{"open", func(rw *rwTest) error {
			f, err := rw.client.Open("/b/new.txt")
			if err == nil {
				content, _ := io.ReadAll(f)
				t.Errorf("read %q", content)
				_ = f.Close()
			}
			return err
		}},
		{"md5sum", func(rw *rwTest) error {
			return rw.fs.execCommand(context.Background(), io.Discard, "md5sum /b/new.txt")
		}},
		{"sha1sum", func(rw *rwTest) error {
			return rw.fs.execCommand(context.Background(), io.Discard, "sha1sum /b/new.txt")
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			rw := newRWTest(t, PermList)
			rw.fake.afterLookup = func(key string) {
				if key == "/buckets/b/new.txt" {
					rw.fake.entries[key] = &filer_pb.Entry{Name: "new.txt", Content: []byte("secret"), Attributes: &filer_pb.FuseAttributes{Uid: 2000, FileMode: 0o600, FileSize: 6}}
				}
			}
			if err := c.do(rw); !errors.Is(err, os.ErrPermission) {
				t.Errorf("got %v, want permission denied", err)
			}
		})
	}
}
