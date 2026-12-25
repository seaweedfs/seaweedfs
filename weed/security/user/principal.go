package user

import (
	"context"
	"errors"
	"slices"
)

// ErrAuthFailed is returned by Store.Authenticate when the supplied
// credentials do not authenticate the user.
var ErrAuthFailed = errors.New("authentication failed")

// CredentialKind identifies the credential presented during authentication.
type CredentialKind int

const (
	CredentialPassword CredentialKind = iota + 1
	CredentialPublicKey
)

// Credential carries the secret or key a client presented to authenticate.
//
// Note: for CredentialPublicKey, SSH servers may call Store.Authenticate during
// unsigned public-key queries before the client proves possession of the private
// key. Stores must treat a public-key check as read-only and must not record a
// completed login, reset lockouts, or provision accounts from it alone.
type Credential struct {
	Kind      CredentialKind
	Password  []byte
	PublicKey string // marshaled SSH public key bytes (ssh.PublicKey.Marshal())
}

// Principal is an authenticated user account and its authorization view.
// Implementations must be safe for concurrent use by multiple goroutines
// (for example, parallel SFTP request workers and multiple SSH channels on
// one connection).
type Principal interface {
	Name() string
	HomeDir() string
	Superuser() bool
	Uid() uint32
	Gid() uint32
	Allowed(path, perm string, isDir bool) bool
	// PermissionPaths returns every path for which this principal has an
	// explicit permission rule. The list must be exhaustive: callers checking
	// recursive operations (such as rename ACL preservation) rely on it to
	// discover every rule under a source or destination subtree.
	PermissionPaths() []string
}

// Store authenticates a user credential and returns the authorized Principal.
// On success (err == nil), Authenticate must return a non-nil Principal.
// clientIP is the remote host address when available and may be empty or a
// non-IP identifier (for example on Unix domain sockets).
type Store interface {
	Authenticate(ctx context.Context, username string, cred Credential, clientIP string) (Principal, error)
}

// LookupStore is optionally implemented by stores that can resolve a Principal
// by username alone (used for SSH user certificate auth, where the CA verified
// the identity outside the store). On success (err == nil), Lookup must return
// a non-nil Principal.
type LookupStore interface {
	Lookup(ctx context.Context, username string) (Principal, error)
}

type userPrincipal struct {
	user *User
}

// NewPrincipal wraps a User as a Principal. Returns nil when u is nil.
func NewPrincipal(u *User) Principal {
	if u == nil {
		return nil
	}
	return userPrincipal{user: u}
}

func (p userPrincipal) Name() string    { return p.user.Username }
func (p userPrincipal) HomeDir() string { return p.user.HomeDir }
func (p userPrincipal) Superuser() bool { return p.user.IsSuperuser() }
func (p userPrincipal) Uid() uint32     { return p.user.Uid }
func (p userPrincipal) Gid() uint32     { return p.user.Gid }
func (p userPrincipal) Allowed(path, perm string, isDir bool) bool {
	return p.user.HasPermission(path, perm, isDir)
}

func (p userPrincipal) PermissionPaths() []string {
	if len(p.user.Permissions) == 0 {
		return nil
	}
	paths := make([]string, 0, len(p.user.Permissions))
	for k := range p.user.Permissions {
		paths = append(paths, k)
	}
	slices.Sort(paths)
	return paths
}
