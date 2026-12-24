package auth

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/security/user"
	"golang.org/x/crypto/ssh"
)

// PasswordAuthenticator handles password-based authentication
type PasswordAuthenticator struct {
	userStore user.Store
	enabled   bool
}

// NewPasswordAuthenticator creates a new password authenticator
func NewPasswordAuthenticator(userStore user.Store, enabled bool) *PasswordAuthenticator {
	return &PasswordAuthenticator{
		userStore: userStore,
		enabled:   enabled,
	}
}

// Enabled returns whether password authentication is enabled
func (a *PasswordAuthenticator) Enabled() bool {
	return a.enabled
}

// Authenticate validates a password for a user.
func (a *PasswordAuthenticator) Authenticate(conn ssh.ConnMetadata, password []byte) (*ssh.Permissions, error) {
	username := conn.User()

	// Check if password auth is enabled
	if !a.enabled {
		return nil, fmt.Errorf("password authentication disabled")
	}

	// An empty password is never valid; skip the store so a store without its
	// own empty-secret check cannot match on zero-length input.
	if len(password) != 0 {
		principal, err := a.userStore.Authenticate(
			context.Background(),
			username,
			user.Credential{Kind: user.CredentialPassword, Password: password},
			clientIP(conn),
		)
		if err == nil && principal != nil {
			return withPrincipal(nil, principal), nil
		}
		if err != nil && !errors.Is(err, user.ErrAuthFailed) {
			glog.Errorf("sftp password auth store error for %q: %v", username, err)
		}
	}

	// Add delay to prevent brute force attacks
	time.Sleep(time.Duration(100+rand.IntN(100)) * time.Millisecond)

	return nil, fmt.Errorf("authentication failed")
}
