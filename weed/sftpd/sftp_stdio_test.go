package sftpd

import (
	"os"
	"path/filepath"
	"testing"
)

func TestStdioUser(t *testing.T) {
	u, err := StdioUser("", "alice", 1000, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if u.HomeDir != "/" || u.Uid != 1000 || len(u.Permissions["/"]) != 1 || u.Permissions["/"][0] != PermAll {
		t.Errorf("without a store got %+v, want the whole filer as uid 1000", u)
	}

	store := filepath.Join(t.TempDir(), "users.json")
	if err := os.WriteFile(store, []byte(`[{"Username":"alice","HomeDir":"/home/alice","Uid":1001,"Permissions":{"/home/alice":["read"]}}]`), 0600); err != nil {
		t.Fatal(err)
	}
	u, err = StdioUser(store, "alice", 1000, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if u.HomeDir != "/home/alice" || u.Uid != 1001 {
		t.Errorf("with a store got %+v, want the stored account", u)
	}
	if _, err := StdioUser(store, "mallory", 1000, 1000); err == nil {
		t.Error("a user missing from the store got a session")
	}
	if _, err := StdioUser(filepath.Join(t.TempDir(), "missing.json"), "alice", 1000, 1000); err == nil {
		t.Error("a missing store file got a session")
	}
}
