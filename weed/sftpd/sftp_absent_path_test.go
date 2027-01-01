package sftpd

import (
	"errors"
	"os"
	"testing"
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
