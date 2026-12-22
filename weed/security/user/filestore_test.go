package user

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func newTestStore(users ...*User) *FileStore {
	s := &FileStore{users: make(map[string]*User)}
	for _, u := range users {
		s.users[u.Username] = u
	}
	return s
}

func TestValidatePasswordRejectsEmpty(t *testing.T) {
	s := newTestStore(
		&User{Username: "keyonly", Password: "", PublicKeys: []string{"ssh-ed25519 AAAA"}},
		&User{Username: "haspass", Password: "s3cret"},
	)

	cases := []struct {
		username string
		password string
		want     bool
	}{
		{"keyonly", "", false}, // public-key-only user must not accept an empty password
		{"keyonly", "wrong", false},
		{"haspass", "", false}, // a real password is never matched by an empty one
		{"haspass", "s3cret", true},
		{"haspass", "wrong", false},
		{"missing", "", false},
	}
	for _, c := range cases {
		_, err := s.Authenticate(context.Background(), c.username, Credential{Kind: CredentialPassword, Password: []byte(c.password)}, "")
		if got := err == nil; got != c.want {
			t.Errorf("Authenticate(%q, %q) ok = %v, want %v (err=%v)", c.username, c.password, got, c.want, err)
		}
	}
}

func TestLoadUsersOmittedUidIsNotRoot(t *testing.T) {
	file := filepath.Join(t.TempDir(), "users.json")
	data := `[
		{"Username": "carol", "Password": "pw", "HomeDir": "/shared", "Permissions": {"/shared": ["read", "list"]}},
		{"Username": "admin", "Password": "pw", "HomeDir": "/", "Uid": 0, "Gid": 0},
		{"Username": "dave", "Password": "pw", "HomeDir": "/dave", "Uid": 1001}
	]`
	if err := os.WriteFile(file, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	s, err := NewFileStore(file)
	if err != nil {
		t.Fatal(err)
	}

	carol, _ := s.GetUser("carol")
	if carol.Uid == 0 || carol.Gid != carol.Uid {
		t.Errorf("carol: Uid=%d Gid=%d, want a non-root Uid with a matching Gid", carol.Uid, carol.Gid)
	}
	admin, _ := s.GetUser("admin")
	if admin.Uid != 0 || admin.Gid != 0 {
		t.Errorf("admin: Uid=%d Gid=%d, want the explicit 0/0", admin.Uid, admin.Gid)
	}
	dave, _ := s.GetUser("dave")
	if dave.Uid != 1001 || dave.Gid != 1001 {
		t.Errorf("dave: Uid=%d Gid=%d, want 1001/1001", dave.Uid, dave.Gid)
	}

	uid := carol.Uid
	if err := s.Reload(); err != nil {
		t.Fatal(err)
	}
	carol, _ = s.GetUser("carol")
	reopened, err := NewFileStore(file)
	if err != nil {
		t.Fatal(err)
	}
	carolAgain, _ := reopened.GetUser("carol")
	if carol.Uid != uid || carol.Gid != uid || carolAgain.Uid != uid || carolAgain.Gid != uid {
		t.Errorf("carol: Uid %d became %d/%d after Reload and %d/%d in a new store", uid, carol.Uid, carol.Gid, carolAgain.Uid, carolAgain.Gid)
	}
}

func TestLoadUsersDefaultUidSkipsTakenIds(t *testing.T) {
	hashed, _ := usernameUid("a", map[uint32]bool{})
	other, _ := usernameUid("b", map[uint32]bool{hashed: true})
	file := filepath.Join(t.TempDir(), "users.json")
	data := fmt.Sprintf(`[
		{"Username": "a", "Password": "pw", "HomeDir": "/a"},
		{"Username": "b", "Password": "pw", "HomeDir": "/b"},
		{"Username": "eve", "Password": "pw", "HomeDir": "/eve", "Uid": %d},
		{"Username": "mallory", "Password": "pw", "HomeDir": "/mallory", "Uid": %d}
	]`, hashed, other)
	if err := os.WriteFile(file, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	s, err := NewFileStore(file)
	if err != nil {
		t.Fatal(err)
	}

	a, _ := s.GetUser("a")
	b, _ := s.GetUser("b")
	if a.Uid == hashed || a.Uid == other || b.Uid == hashed || b.Uid == other || a.Uid == b.Uid {
		t.Errorf("a=%d b=%d share an id with each other or with eve=%d, mallory=%d", a.Uid, b.Uid, hashed, other)
	}

	uidA, uidB := a.Uid, b.Uid
	reopened, err := NewFileStore(file)
	if err != nil {
		t.Fatal(err)
	}
	a, _ = reopened.GetUser("a")
	b, _ = reopened.GetUser("b")
	if a.Uid != uidA || b.Uid != uidB {
		t.Errorf("a %d -> %d, b %d -> %d in a new store", uidA, a.Uid, uidB, b.Uid)
	}
}

func TestLoadUsersRejectsNoFreeDefaultUid(t *testing.T) {
	file := filepath.Join(t.TempDir(), "users.json")
	if err := os.WriteFile(file, []byte(`[{"Username": "carol", "Password": "pw", "HomeDir": "/carol"}]`), 0600); err != nil {
		t.Fatal(err)
	}
	s, err := NewFileStore(file)
	if err != nil {
		t.Fatal(err)
	}

	var b strings.Builder
	b.WriteString(`[{"Username": "a", "Password": "pw", "HomeDir": "/a"}`)
	for uid := 1000; uid < 60000; uid++ {
		fmt.Fprintf(&b, `,{"Username": "u%d", "Password": "pw", "HomeDir": "/u", "Uid": %d}`, uid, uid)
	}
	b.WriteString("]")
	if err := os.WriteFile(file, []byte(b.String()), 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.Reload(); err == nil {
		a, _ := s.GetUser("a")
		t.Fatalf("Reload succeeded with every id taken, a got Uid %d", a.Uid)
	}
	if _, err := s.GetUser("carol"); err != nil {
		t.Errorf("carol is gone after a failed Reload: %v", err)
	}
}
