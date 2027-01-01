package sftpd

import (
	"errors"
	"os"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A name with a backslash follows the rule for the path it spells with slashes,
// whether the entry exists or not.
func TestBackslashNameFollowsTheSubdirectoryRule(t *testing.T) {
	rw := newRWTest(t, PermAll)
	rw.fs.user.Permissions["/buckets/b/hr"] = []string{}
	stored := func(name string, isDir bool) {
		rw.fake.entries["/buckets/b/"+name] = &filer_pb.Entry{Name: name, IsDirectory: isDir, Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileSize: 1, FileMode: 0o644, Uid: 1000}}
	}
	stored(`hr\old.txt`, false)
	stored(`hr\dir`, true)
	stored(`other\old.txt`, false)

	create := os.O_WRONLY | os.O_CREATE | os.O_TRUNC
	open := func(name string, flags int) error {
		f, err := rw.client.OpenFile(name, flags)
		if err == nil {
			err = f.Close()
		}
		return err
	}
	ops := map[string]func(dir string) error{
		"read":            func(dir string) error { return open(dir+"old.txt", os.O_RDONLY) },
		"overwrite":       func(dir string) error { return open(dir+"old.txt", create) },
		"create":          func(dir string) error { return open(dir+"new.txt", create) },
		"chmod":           func(dir string) error { return rw.client.Chmod(dir+"old.txt", 0o600) },
		"rename to":       func(dir string) error { return rw.client.Rename("/b/rw.txt", dir+"new2.txt") },
		"posix rename to": func(dir string) error { return rw.client.PosixRename("/b/rw.txt", dir+"new2.txt") },
		"rename from":     func(dir string) error { return rw.client.Rename(dir+"old.txt", "/b/moved.txt") },
		"mkdir":           func(dir string) error { return rw.client.Mkdir(dir + "newdir") },
		"remove":          func(dir string) error { return rw.client.Remove(dir + "old.txt") },
	}
	for name, op := range ops {
		if err := op(`/b/hr\`); !errors.Is(err, os.ErrPermission) {
			t.Errorf("%s below the restricted directory = %v, want permission denied", name, err)
		}
		if err := op(`/b/other\`); err != nil {
			t.Errorf("%s without a stricter rule: %v", name, err)
		}
	}
	if err := open(`/b/hr\dir/f.txt`, create); !errors.Is(err, os.ErrPermission) {
		t.Errorf("create in a directory with such a name = %v, want permission denied", err)
	}
}

// A rule can itself name a path with a backslash, as the home of a domain user.
func TestBackslashInTheRuleItself(t *testing.T) {
	rw := newRWTest(t)
	rw.fs.user.Permissions = map[string][]string{
		`/buckets/b/CORP\alice`:    {PermAll},
		`/buckets/b/CORP\alice/hr`: {},
		`/buckets/b/CORP`:          {},
	}
	home := `/buckets/b/CORP\alice`
	for _, c := range []struct {
		path    string
		allowed bool
	}{
		{home + "/a.txt", true},
		{home + `/sub\a.txt`, true},
		{home + `/hr\a.txt`, false},
		{`/buckets/b/CORP\bob`, false},
	} {
		err := rw.fs.checkEntryPermission(c.path, &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}}, PermRead)
		if c.allowed && err != nil || !c.allowed && !errors.Is(err, os.ErrPermission) {
			t.Errorf("%s: %v, want allowed=%v", c.path, err, c.allowed)
		}
	}
}
