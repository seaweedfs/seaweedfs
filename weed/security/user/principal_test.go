package user

import (
	"context"
	"errors"
	"slices"
	"testing"

	"golang.org/x/crypto/bcrypt"
)

func TestNewPrincipalNil(t *testing.T) {
	if NewPrincipal(nil) != nil {
		t.Fatal("NewPrincipal(nil) returned non-nil")
	}
}

func TestUserPrincipalMethods(t *testing.T) {
	u := &User{
		Username: "alice",
		HomeDir:  "/home/alice",
		Uid:      1001,
		Gid:      1002,
		Permissions: map[string][]string{
			"/home/alice/ro": {PermRead},
			"/home/alice":    {PermAll},
		},
	}
	p := NewPrincipal(u)
	if p.Name() != "alice" || p.HomeDir() != "/home/alice" || p.Uid() != 1001 || p.Gid() != 1002 {
		t.Fatalf("unexpected principal fields: %+v", p)
	}
	if p.Superuser() {
		t.Error("regular user reported as superuser")
	}
	if !p.Allowed("/home/alice/file.txt", PermWrite, false) {
		t.Error("expected write in home to be allowed")
	}
	if p.Allowed("/home/alice/ro/file.txt", PermWrite, false) {
		t.Error("expected write in ro subtree to be denied")
	}
	wantPaths := []string{"/home/alice", "/home/alice/ro"}
	if got := p.PermissionPaths(); !slices.Equal(got, wantPaths) {
		t.Errorf("PermissionPaths() = %v, want %v", got, wantPaths)
	}
}

func TestFileStoreAuthenticatePasswordAndPublicKey(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte("bcrypt-pw"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	s := newTestStore(
		&User{
			Username:   "alice",
			Password:   string(hash),
			PublicKeys: []string{"marshaled-key-1"},
			HomeDir:    "/home/alice",
			Uid:        1001,
			Gid:        1001,
			Permissions: map[string][]string{
				"/home/alice": {PermAll},
			},
		},
		&User{
			Username: "bob",
			Password: "plain-pw",
			HomeDir:  "/home/bob",
			Uid:      1002,
			Gid:      1002,
		},
	)
	s.refreshBcryptCostLocked()

	ctx := context.Background()

	// Password auth (bcrypt)
	p, err := s.Authenticate(ctx, "alice", Credential{Kind: CredentialPassword, Password: []byte("bcrypt-pw")}, "127.0.0.1")
	if err != nil {
		t.Fatalf("bcrypt password auth failed: %v", err)
	}
	if p.Name() != "alice" || p.HomeDir() != "/home/alice" {
		t.Fatalf("unexpected principal: name=%q home=%q", p.Name(), p.HomeDir())
	}

	// Password auth (plaintext)
	p, err = s.Authenticate(ctx, "bob", Credential{Kind: CredentialPassword, Password: []byte("plain-pw")}, "127.0.0.1")
	if err != nil || p.Name() != "bob" {
		t.Fatalf("plaintext password auth failed: p=%v err=%v", p, err)
	}

	// Wrong password, empty password, unknown user
	for _, tc := range []struct {
		name string
		user string
		cred Credential
	}{
		{"wrong password", "alice", Credential{Kind: CredentialPassword, Password: []byte("wrong")}},
		{"empty password", "alice", Credential{Kind: CredentialPassword, Password: nil}},
		{"unknown user password", "nobody", Credential{Kind: CredentialPassword, Password: []byte("plain-pw")}},
		{"wrong pubkey", "alice", Credential{Kind: CredentialPublicKey, PublicKey: "other-key"}},
		{"empty pubkey", "alice", Credential{Kind: CredentialPublicKey, PublicKey: ""}},
		{"unknown user pubkey", "nobody", Credential{Kind: CredentialPublicKey, PublicKey: "marshaled-key-1"}},
		{"unknown credential kind", "alice", Credential{Kind: 0}},
	} {
		if got, err := s.Authenticate(ctx, tc.user, tc.cred, "127.0.0.1"); !errors.Is(err, ErrAuthFailed) || got != nil {
			t.Errorf("%s: Authenticate = (%v, %v), want (nil, ErrAuthFailed)", tc.name, got, err)
		}
	}

	// Public key auth
	p, err = s.Authenticate(ctx, "alice", Credential{Kind: CredentialPublicKey, PublicKey: "marshaled-key-1"}, "127.0.0.1")
	if err != nil || p.Name() != "alice" {
		t.Fatalf("public key auth failed: p=%v err=%v", p, err)
	}

	// Canceled context fails closed
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.Authenticate(canceledCtx, "bob", Credential{Kind: CredentialPassword, Password: []byte("plain-pw")}, "127.0.0.1"); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled Authenticate err = %v, want context.Canceled", err)
	}
}

func TestFileStoreLookup(t *testing.T) {
	s := newTestStore(&User{Username: "alice", HomeDir: "/home/alice", Uid: 1001, Gid: 1001})

	p, err := s.Lookup(context.Background(), "alice")
	if err != nil {
		t.Fatalf("Lookup(alice): %v", err)
	}
	if p.Name() != "alice" || p.HomeDir() != "/home/alice" {
		t.Fatalf("unexpected principal: name=%q home=%q", p.Name(), p.HomeDir())
	}

	_, err = s.Lookup(context.Background(), "missing")
	var notFound *UserNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("Lookup(missing) err = %v, want *UserNotFoundError", err)
	}
}
