package user

import "testing"

func TestPathWithin(t *testing.T) {
	cases := []struct {
		base      string
		candidate string
		want      bool
	}{
		{"/", "/", true},
		{"/", "/a/b", true},
		{"/home/alice", "/home/alice", true},
		{"/home/alice", "/home/alice/", true},
		{"/home/alice/", "/home/alice/doc.txt", true},
		{"/home/alice", "/home/alice-other", false},
		{"/home/alice", "/home/alice-other/x", false},
		{"/home/alice", "/home", false},
		{"/home/alice", "/home/alice/../bob", false},
	}
	for _, tc := range cases {
		if got := PathWithin(tc.base, tc.candidate); got != tc.want {
			t.Errorf("PathWithin(%q, %q) = %v, want %v", tc.base, tc.candidate, got, tc.want)
		}
	}
}

func TestIsSuperuser(t *testing.T) {
	var nilUser *User
	if nilUser.IsSuperuser() {
		t.Error("nil user reported as superuser")
	}
	if !(&User{Username: "root", Uid: 1000}).IsSuperuser() {
		t.Error("root username not reported as superuser")
	}
	if !(&User{Username: "admin", Uid: 0}).IsSuperuser() {
		t.Error("Uid 0 not reported as superuser")
	}
	if (&User{Username: "alice", Uid: 1000}).IsSuperuser() {
		t.Error("regular user reported as superuser")
	}
}

func TestHasPermissionMostSpecificWins(t *testing.T) {
	u := &User{Permissions: map[string][]string{
		"/":                    {PermRead},
		"/home/alice":          {PermAll},
		"/home/alice/readonly": {PermRead, PermList},
		"/home/alice/empty":    {},
	}}
	if !u.HasPermission("/home/alice/doc.txt", PermWrite, false) {
		t.Error("write in home denied")
	}
	if u.HasPermission("/home/alice/readonly/doc.txt", PermWrite, false) {
		t.Error("write in read-only subtree allowed")
	}
	if !u.HasPermission("/home/alice/readonly", PermRead, true) {
		t.Error("read on read-only dir denied")
	}
	if !u.HasPermission("/home/alice/readonly", PermExecute, true) {
		t.Error("list should grant execute on directory")
	}
	if u.HasPermission("/home/alice/empty/file.txt", PermRead, false) {
		t.Error("empty more-specific rule should not fall back to parent rule")
	}
	if u.HasPermission("/home/alice-other/x", PermWrite, false) {
		t.Error("sibling prefix matched /home/alice rule")
	}
	if !u.HasPermission("/home/alice-other/x", PermRead, false) {
		t.Error("root fallback rule should apply to /home/alice-other/x")
	}
}

func TestHasPermissionRules(t *testing.T) {
	var nilUser *User
	if nilUser.HasPermission("/a", PermRead, false) {
		t.Error("nil user granted permission")
	}

	cases := []struct {
		name  string
		perms []string
		req   string
		isDir bool
		want  bool
	}{
		{"admin grants all", []string{PermAdmin}, PermDelete, false, true},
		{"wildcard grants all", []string{PermAll}, PermMkdir, true, true},
		{"readwrite grants read", []string{PermReadWrite}, PermRead, false, true},
		{"readwrite grants write", []string{PermReadWrite}, PermWrite, false, true},
		{"readwrite denies delete", []string{PermReadWrite}, PermDelete, false, false},
		{"list grants read on dir", []string{PermList}, PermRead, true, true},
		{"list grants execute on dir", []string{PermList}, PermExecute, true, true},
		{"list denies read on file", []string{PermList}, PermRead, false, false},
		{"traverse grants execute on dir", []string{PermTraverse}, PermExecute, true, true},
		{"traverse denies execute on file", []string{PermTraverse}, PermExecute, false, false},
	}
	for _, tc := range cases {
		u := &User{Permissions: map[string][]string{"/data": tc.perms}}
		if got := u.HasPermission("/data/item", tc.req, tc.isDir); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestHasPermissionDuplicateUncleanedKeysFailClosed(t *testing.T) {
	u := &User{Permissions: map[string][]string{
		"/data":  {PermRead},
		"/data/": {PermAll},
	}}
	// Run repeatedly to ensure map iteration order cannot change the result.
	for i := 0; i < 50; i++ {
		if !u.HasPermission("/data/file.txt", PermRead, false) {
			t.Fatal("read denied when both duplicate keys grant read")
		}
		if u.HasPermission("/data/file.txt", PermWrite, false) {
			t.Fatal("write allowed despite restricting duplicate key")
		}
	}
}
