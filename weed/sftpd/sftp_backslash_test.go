package sftpd

import (
	"errors"
	"os"
	"path"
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

// A rename compares the permissions of names with a backslash by the rule that
// holds for them, on both sides and for what is inside a moved directory.
func TestRenameKeepsTheRuleOfBackslashNames(t *testing.T) {
	writeOnly := []string{PermWrite, PermDelete, "rename"}
	for _, c := range []struct {
		name     string
		rules    map[string][]string
		dirs     []string
		files    []string
		from, to string
		allowed  bool
	}{
		{"file", map[string][]string{"/hr": writeOnly}, nil,
			[]string{`/hr\a.txt`}, `/hr\a.txt`, "/public.txt", false},
		{"file that stays under the rule", map[string][]string{"/hr": writeOnly}, nil,
			[]string{`/hr\a.txt`}, `/hr\a.txt`, `/hr\b.txt`, true},
		{"from the folder to the name", map[string][]string{"/hr": writeOnly}, []string{"/hr"},
			[]string{"/hr/a.txt"}, "/hr/a.txt", `/hr\a.txt`, true},
		{"from the name to the folder", map[string][]string{"/hr": writeOnly}, []string{"/hr"},
			[]string{`/hr\a.txt`}, `/hr\a.txt`, "/hr/a.txt", true},
		{"into a name with a stricter rule", map[string][]string{"/hr": writeOnly}, nil,
			[]string{"/a.txt"}, "/a.txt", `/hr\a.txt`, true},
		{"into a name whose rule allows more", map[string][]string{"/in": writeOnly, "/in/all": {PermAll}}, []string{"/in"},
			[]string{"/in/a.txt"}, "/in/a.txt", `/in/all\a.txt`, true},
		{"child of a moved directory", map[string][]string{"/d/hr": writeOnly}, []string{"/d"},
			[]string{`/d/hr\a.txt`}, "/d", "/e", false},
		{"deeper child", map[string][]string{"/d/x/hr": writeOnly}, []string{"/d", "/d/x"},
			[]string{"/d/a.txt", `/d/x/hr\a.txt`}, "/d", "/e", false},
		{"child of a moved directory with such a name", map[string][]string{"/x/d/hr": writeOnly}, []string{`/x\d`, `/x\d/hr`},
			[]string{`/x\d/hr/a.txt`}, `/x\d`, "/e", false},
		{"into a name with a parent segment", map[string][]string{"/hr": writeOnly}, []string{"/hr", "/d"},
			[]string{"/hr/a.txt"}, "/hr/a.txt", `/d/..\hr\a.txt`, false},
		{"child without a stricter rule", map[string][]string{"/d/hr": writeOnly}, []string{"/d"},
			[]string{`/d/other\a.txt`}, "/d", "/e", true},
		{"child that a rule below the target name allows more", map[string][]string{"/a": writeOnly, "/out/x/d": writeOnly, "/out/x/d/hr/f": {PermAll}}, []string{"/a", "/out"},
			[]string{`/a/hr\f`}, "/a", `/out/x\d`, false},
		{"plain child that a rule below the target name allows more", map[string][]string{"/a": writeOnly, "/out/x/d": writeOnly, "/out/x/d/f": {PermAll}}, []string{"/a", "/out"},
			[]string{"/a/f"}, "/a", `/out/x\d`, false},
		{"child that a rule below the target name does not allow more", map[string][]string{"/a": writeOnly, "/out/x/d": writeOnly, "/out/x/d/f": writeOnly}, []string{"/a", "/out"},
			[]string{"/a/f"}, "/a", `/out/x\d`, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			rw := newRWTest(t, PermAll)
			for p, perms := range c.rules {
				rw.fs.user.Permissions["/buckets/b"+p] = perms
			}
			store := func(p string, isDir bool) {
				rw.fake.entries["/buckets/b"+p] = &filer_pb.Entry{Name: path.Base(p), IsDirectory: isDir, Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Uid: 1000}}
			}
			for _, p := range c.dirs {
				store(p, true)
			}
			for _, p := range c.files {
				store(p, false)
			}
			err := rw.client.Rename("/b"+c.from, "/b"+c.to)
			if c.allowed && err != nil || !c.allowed && !errors.Is(err, os.ErrPermission) {
				t.Errorf("rename = %v, want allowed=%v", err, c.allowed)
			}
			want := 0
			if c.allowed {
				want = 1
			}
			if got := len(rw.fake.renameRequests()); got != want {
				t.Errorf("%d renames reached the filer, want %d", got, want)
			}
		})
	}
}

// The rule of a single file holds for both spellings of its name before the
// file exists.
func TestAbsentBackslashNameFollowsTheRuleOfTheFile(t *testing.T) {
	rw := newRWTest(t, PermAll)
	rw.fs.user.Permissions["/buckets/b/hr/slash.txt"] = []string{PermRead}
	rw.fs.user.Permissions[`/buckets/b/hr\literal.txt`] = []string{PermRead}
	rw.fs.user.Permissions["/buckets/b/hr/open.txt"] = []string{PermRead, PermWrite}
	for name, allowed := range map[string]bool{
		`/b/hr\slash.txt`:   false,
		`/b/hr\literal.txt`: false,
		`/b/hr\open.txt`:    true,
		`/b/hr\other.txt`:   true,
	} {
		f, err := rw.client.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC)
		if err == nil {
			err = f.Close()
		}
		if allowed && err != nil || !allowed && !errors.Is(err, os.ErrPermission) {
			t.Errorf("create %s = %v, want allowed=%v", name, err, allowed)
		}
	}
}

// A name that spells a parent segment would change its rule with every move of
// its directory, so it has no permissions at all.
func TestBackslashNameWithParentSegment(t *testing.T) {
	rw := newRWTest(t, PermAll)
	names := map[string]bool{`/b/..\b\a.txt`: false, `/b/d\..\a.txt`: false, `/b/d\..`: false, `/b/.\a.txt`: true, `/b/d\..a.txt`: true}
	for name := range names {
		rw.fake.entries["/buckets"+name] = &filer_pb.Entry{Name: path.Base(name), Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, Uid: 1000}}
	}
	for name, allowed := range names {
		for op, err := range map[string]error{
			"chmod":  rw.client.Chmod(name, 0o600),
			"create": rw.fs.CheckFilePermission("/buckets"+name+"new", PermWrite),
		} {
			if op == "create" && name == `/b/d\..` {
				continue // "..new" is an ordinary name
			}
			if allowed && err != nil || !allowed && !errors.Is(err, os.ErrPermission) {
				t.Errorf("%s %s = %v, want allowed=%v", op, name, err, allowed)
			}
		}
	}
}
