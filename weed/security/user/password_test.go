package user

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/crypto/bcrypt"
)

func TestCheckPasswordBcrypt(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte("s3cret"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	stored := string(hash)
	if !looksLikeBcryptHash(stored) {
		t.Fatalf("%q not recognised as bcrypt", stored)
	}
	if !CheckPassword(stored, []byte("s3cret")) {
		t.Error("correct password rejected")
	}
	if CheckPassword(stored, []byte("wrong")) {
		t.Error("wrong password accepted")
	}
	// the hash itself must not work as a password
	if CheckPassword(stored, []byte(stored)) {
		t.Error("hash accepted as its own password")
	}
	// $2b$ and $2y$ (htpasswd -B) variants
	for _, prefix := range []string{"$2b$", "$2y$"} {
		variant := prefix + stored[4:]
		if !CheckPassword(variant, []byte("s3cret")) {
			t.Errorf("%s variant rejected", prefix)
		}
		if CheckPassword(variant, []byte(variant)) {
			t.Errorf("%s variant accepted as its own password", prefix)
		}
	}
	// malformed 60-byte bcrypt-prefixed string must fail closed, never match as plaintext
	malformed := "$2a$" + strings.Repeat("x", 56)
	if CheckPassword(malformed, []byte(malformed)) {
		t.Error("malformed bcrypt hash matched as plaintext")
	}
	// truncated (59-byte) and trailing-whitespace (61-byte) hashes must fail closed:
	// neither the real password nor the mangled hash string may be accepted.
	truncated := stored[:59]
	if CheckPassword(truncated, []byte("s3cret")) || CheckPassword(truncated, []byte(truncated)) {
		t.Error("truncated bcrypt hash accepted")
	}
	for _, padded := range []string{stored + "\n", stored + " "} {
		if CheckPassword(padded, []byte("s3cret")) || CheckPassword(padded, []byte(padded)) {
			t.Errorf("padded bcrypt hash %q accepted", padded)
		}
	}
}

func TestCheckPasswordPlaintextStillWorks(t *testing.T) {
	if !CheckPassword("plain", []byte("plain")) {
		t.Error("plaintext password rejected")
	}
	// a plaintext password that merely starts like a bcrypt hash is compared as plaintext
	if !CheckPassword("$2b$short", []byte("$2b$short")) {
		t.Error("short $2b$ plaintext rejected")
	}
	if CheckPassword("", []byte("")) || CheckPassword("x", nil) {
		t.Error("empty password accepted")
	}
}

func TestFileStoreValidatePasswordBcrypt(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte("hunter2"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	s := newTestStore(
		&User{Username: "alice", Password: string(hash)},
		&User{Username: "bob", Password: "plain"},
		&User{Username: "keyonly", Password: "", PublicKeys: []string{"ssh-ed25519 AAAA"}},
	)
	s.refreshHasBcryptLocked()
	if !s.hasBcrypt {
		t.Fatal("expected hasBcrypt to be true")
	}
	if !s.ValidatePassword("alice", []byte("hunter2")) {
		t.Error("FileStore rejected valid bcrypt password")
	}
	if s.ValidatePassword("alice", []byte("wrong")) {
		t.Error("FileStore accepted wrong bcrypt password")
	}
	if s.ValidatePassword("alice", hash) {
		t.Error("FileStore accepted bcrypt hash as plaintext password")
	}
	if s.ValidatePassword("unknown", []byte("hunter2")) {
		t.Error("FileStore accepted unknown user")
	}
	if s.ValidatePassword("keyonly", []byte("hunter2")) {
		t.Error("FileStore accepted password for key-only user")
	}
	if !s.ValidatePassword("bob", []byte("plain")) {
		t.Error("FileStore rejected valid plaintext password")
	}
}

// The bcrypt flag must follow every path that changes the users: initial load,
// SaveUser, DeleteUser and Reload.
func TestFileStoreTracksBcryptAcrossUpdates(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte("hunter2"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "users.json")
	writeUsers := func(password string) {
		t.Helper()
		data := `[{"Username":"bob","Password":"` + password + `","Uid":1001}]`
		if err := os.WriteFile(file, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	check := func(s *FileStore, step string, want bool) {
		t.Helper()
		if s.hasBcrypt != want {
			t.Errorf("%s: hasBcrypt = %v, want %v", step, s.hasBcrypt, want)
		}
	}

	writeUsers("plain")
	s, err := NewFileStore(file)
	if err != nil {
		t.Fatal(err)
	}
	check(s, "load plaintext", false)

	if err := s.SaveUser(&User{Username: "alice", Password: string(hash), Uid: 1002}); err != nil {
		t.Fatal(err)
	}
	check(s, "save bcrypt user", true)
	if !s.ValidatePassword("alice", []byte("hunter2")) {
		t.Error("saved bcrypt user rejected")
	}

	// what SaveUser wrote must load back as a working bcrypt user
	reopened, err := NewFileStore(file)
	if err != nil {
		t.Fatal(err)
	}
	check(reopened, "load bcrypt", true)
	if !reopened.ValidatePassword("alice", []byte("hunter2")) {
		t.Error("bcrypt user rejected after loading the file")
	}

	if err := s.DeleteUser("alice"); err != nil {
		t.Fatal(err)
	}
	check(s, "delete bcrypt user", false)

	writeUsers(string(hash))
	if err := s.Reload(); err != nil {
		t.Fatal(err)
	}
	check(s, "reload bcrypt", true)
	if !s.ValidatePassword("bob", []byte("hunter2")) {
		t.Error("bcrypt user rejected after reload")
	}
}
