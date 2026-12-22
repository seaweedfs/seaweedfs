package user

import (
	"context"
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

func TestFileStoreAuthenticateBcrypt(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte("hunter2"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	s := newTestStore(
		&User{Username: "alice", Password: string(hash)},
		&User{Username: "bob", Password: "plain"},
		&User{Username: "keyonly", Password: "", PublicKeys: []string{"ssh-ed25519 AAAA"}},
	)
	s.refreshBcryptCostLocked()

	var dummyCalls int
	origDummy := dummyBcryptCompare
	dummyBcryptCompare = func(int, []byte) { dummyCalls++ }
	t.Cleanup(func() { dummyBcryptCompare = origDummy })

	if !passwordOK(s, "alice", []byte("hunter2")) {
		t.Error("FileStore rejected valid bcrypt password")
	}
	if passwordOK(s, "alice", []byte("wrong")) {
		t.Error("FileStore accepted wrong bcrypt password")
	}
	if passwordOK(s, "alice", hash) {
		t.Error("FileStore accepted bcrypt hash as plaintext password")
	}
	if dummyCalls != 0 {
		t.Errorf("dummy bcrypt ran %d times on existing bcrypt user, want 0", dummyCalls)
	}
	if passwordOK(s, "unknown", []byte("hunter2")) {
		t.Error("FileStore accepted unknown user")
	}
	if passwordOK(s, "keyonly", []byte("hunter2")) {
		t.Error("FileStore accepted password for key-only user")
	}
	if dummyCalls != 2 {
		t.Errorf("dummy bcrypt ran %d times for unknown/keyonly users, want 2", dummyCalls)
	}
	if !passwordOK(s, "bob", []byte("plain")) {
		t.Error("FileStore rejected valid plaintext password")
	}
}

func passwordOK(s *FileStore, username string, password []byte) bool {
	p, err := s.Authenticate(context.Background(), username, Credential{Kind: CredentialPassword, Password: password}, "")
	return err == nil && p != nil
}

// The bcrypt cost must follow every path that changes the users: initial load,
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
	check := func(s *FileStore, step string, want int) {
		t.Helper()
		if s.maxBcryptCost != want {
			t.Errorf("%s: maxBcryptCost = %d, want %d", step, s.maxBcryptCost, want)
		}
	}

	writeUsers("plain")
	s, err := NewFileStore(file)
	if err != nil {
		t.Fatal(err)
	}
	check(s, "load plaintext", 0)

	if err := s.SaveUser(&User{Username: "alice", Password: string(hash), Uid: 1002}); err != nil {
		t.Fatal(err)
	}
	check(s, "save bcrypt user", bcrypt.MinCost)
	if !passwordOK(s, "alice", []byte("hunter2")) {
		t.Error("saved bcrypt user rejected")
	}

	// what SaveUser wrote must load back as a working bcrypt user
	reopened, err := NewFileStore(file)
	if err != nil {
		t.Fatal(err)
	}
	check(reopened, "load bcrypt", bcrypt.MinCost)
	if !passwordOK(reopened, "alice", []byte("hunter2")) {
		t.Error("bcrypt user rejected after loading the file")
	}

	if err := s.DeleteUser("alice"); err != nil {
		t.Fatal(err)
	}
	check(s, "delete bcrypt user", 0)

	writeUsers(string(hash))
	if err := s.Reload(); err != nil {
		t.Fatal(err)
	}
	check(s, "reload bcrypt", bcrypt.MinCost)
	if !passwordOK(s, "bob", []byte("hunter2")) {
		t.Error("bcrypt user rejected after reload")
	}
}

// In a store with bcrypt hashes, a failed login that skips the real bcrypt
// check runs a dummy one at the highest cost in the store.
func TestFileStoreDummyBcryptCompare(t *testing.T) {
	low, err := bcrypt.GenerateFromPassword([]byte("hunter2"), 4)
	if err != nil {
		t.Fatal(err)
	}
	high, err := bcrypt.GenerateFromPassword([]byte("hunter2"), 5)
	if err != nil {
		t.Fatal(err)
	}

	var costs []int
	orig := dummyBcryptCompare
	dummyBcryptCompare = func(cost int, _ []byte) { costs = append(costs, cost) }
	t.Cleanup(func() { dummyBcryptCompare = orig })

	plainUsers := []*User{
		{Username: "bob", Password: "plain"},
		{Username: "keyonly"},
		{Username: "broken", Password: string(low[:59])},
		{Username: "badsalt", Password: "$2a$06$" + strings.Repeat("!", 53)},
	}
	mixed := newTestStore(append([]*User{
		{Username: "alice", Password: string(low)},
		{Username: "carol", Password: string(high)},
	}, plainUsers...)...)
	mixed.refreshBcryptCostLocked()
	plain := newTestStore(plainUsers...)
	plain.refreshBcryptCostLocked()

	for _, c := range []struct {
		name, username, password string
		store                    *FileStore
		wantOK, wantDummy        bool
	}{
		{"unknown user", "nobody", "wrong", mixed, false, true},
		{"key-only user", "keyonly", "wrong", mixed, false, true},
		{"plaintext user, wrong password", "bob", "wrong", mixed, false, true},
		{"malformed hash", "broken", "hunter2", mixed, false, true},
		{"malformed salt", "badsalt", "hunter2", mixed, false, true},
		{"bcrypt user, wrong password", "alice", "wrong", mixed, false, false},
		{"bcrypt user, right password", "alice", "hunter2", mixed, true, false},
		{"plaintext user, right password", "bob", "plain", mixed, true, false},
		{"empty password", "nobody", "", mixed, false, false},
		{"store without bcrypt", "nobody", "wrong", plain, false, false},
	} {
		costs = nil
		if got := passwordOK(c.store, c.username, []byte(c.password)); got != c.wantOK {
			t.Errorf("%s: Authenticate ok = %v, want %v", c.name, got, c.wantOK)
		}
		if c.wantDummy && (len(costs) != 1 || costs[0] != 5) {
			t.Errorf("%s: dummy costs = %v, want [5]", c.name, costs)
		}
		if !c.wantDummy && len(costs) != 0 {
			t.Errorf("%s: dummy ran at %v, want none", c.name, costs)
		}
	}
}

func TestBcryptCost(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte("hunter2"), 5)
	if err != nil {
		t.Fatal(err)
	}
	valid := string(hash)
	for _, c := range []struct {
		name, stored string
		want         int
	}{
		{"valid", valid, 5},
		{"valid $2y$", "$2y$" + valid[4:], 5},
		{"plaintext", "plain", 0},
		{"empty", "", 0},
		{"truncated", valid[:59], 0},
		{"trailing newline", valid + "\n", 0},
		{"cost out of range", "$2a$99$" + valid[7:], 0},
		{"bad separator after cost", valid[:6] + "X" + valid[7:], 0},
		{"signed cost", "$2a$+5$" + valid[7:], 0},
		{"bad character first in salt", valid[:7] + "!" + valid[8:], 0},
		{"bad character inside salt", valid[:15] + "!" + valid[16:], 0},
		{"newline inside salt", valid[:15] + "\n" + valid[16:], 0},
		{"bad character inside digest", valid[:40] + "!" + valid[41:], 0},
	} {
		if got := bcryptCost(c.stored); got != c.want {
			t.Errorf("%s: bcryptCost = %d, want %d", c.name, got, c.want)
		}
		if got := CheckPassword(c.stored, []byte("hunter2")); got != (c.want > 0) {
			t.Errorf("%s: CheckPassword = %v, want %v", c.name, got, c.want > 0)
		}
	}
	// a broken dummy hash would fail at once and give the timing away
	for _, cost := range []int{4, 10, 31} {
		if got := bcryptCost(dummyBcryptHash(cost)); got != cost {
			t.Errorf("bcryptCost(dummyBcryptHash(%d)) = %d", cost, got)
		}
	}
}
