package user

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"os"
	"path"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"golang.org/x/crypto/ssh"
)

// FileStore implements Store and LookupStore using a JSON file.
type FileStore struct {
	filePath      string
	users         map[string]*User
	maxBcryptCost int // highest cost among the users' hashes, 0 without any
	mu            sync.RWMutex
}

// UserNotFoundError is returned when a user is not found
type UserNotFoundError struct {
	Username string
}

func (e *UserNotFoundError) Error() string {
	return fmt.Sprintf("user not found: %s", e.Username)
}

// NewFileStore creates a new user store from a JSON file
func NewFileStore(filePath string) (*FileStore, error) {
	store := &FileStore{
		filePath: filePath,
		users:    make(map[string]*User),
	}

	// Create the file if it doesn't exist
	if _, err := os.Stat(filePath); os.IsNotExist(err) {
		// Create an empty users array
		if err := os.WriteFile(filePath, []byte("[]"), 0600); err != nil {
			return nil, fmt.Errorf("failed to create user store file: %w", err)
		}
	}

	if err := store.loadUsers(); err != nil {
		return nil, err
	}

	return store, nil
}

// loadUsers loads users from the JSON file
func (s *FileStore) loadUsers() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := os.ReadFile(s.filePath)
	if err != nil {
		return fmt.Errorf("failed to read user store file: %w", err)
	}

	var users []*User
	if err := json.Unmarshal(data, &users); err != nil {
		return fmt.Errorf("failed to parse user store file: %w", err)
	}
	var ids []struct{ Uid, Gid *uint32 }
	if err := json.Unmarshal(data, &ids); err != nil {
		return fmt.Errorf("failed to parse user store file: %w", err)
	}

	taken := make(map[uint32]bool)
	for idx, user := range users {
		if ids[idx].Uid != nil {
			taken[user.Uid] = true
		}
	}
	for idx, user := range users {
		// An omitted Uid must not decode to 0, which grants root access.
		if ids[idx].Uid == nil {
			uid, ok := usernameUid(user.Username, taken)
			if !ok {
				return fmt.Errorf("no free Uid for sftp user %s, set one in the user store file", user.Username)
			}
			user.Uid = uid
			glog.V(0).Infof("sftp user %s has no Uid, using %d", user.Username, user.Uid)
		}
		if ids[idx].Gid == nil {
			user.Gid = user.Uid
		}
	}

	// Clear existing users and add the loaded ones
	s.users = make(map[string]*User)
	for _, user := range users {
		// Process public keys to ensure they're in the correct format
		for i, keyData := range user.PublicKeys {
			// Try to parse the key as an authorized key format
			pubKey, _, _, _, err := ssh.ParseAuthorizedKey([]byte(keyData))
			if err == nil {
				// If successful, store the marshaled binary format
				user.PublicKeys[i] = string(pubKey.Marshal())
			}
		}
		// Clean HomeDir to handle trailing slashes and normalize path
		if user.HomeDir != "" {
			user.HomeDir = path.Clean(user.HomeDir)
		}
		if looksLikeBcryptHash(user.Password) && bcryptCost(user.Password) == 0 {
			glog.Warningf("user %s has a malformed bcrypt hash as password, password logins will fail", user.Username)
		}
		s.users[user.Username] = user

	}
	s.refreshBcryptCostLocked()

	return nil
}

func (s *FileStore) refreshBcryptCostLocked() {
	s.maxBcryptCost = 0
	for _, u := range s.users {
		s.maxBcryptCost = max(s.maxBcryptCost, bcryptCost(u.Password))
	}
}

// usernameUid picks an id in NewUser's range that stays the same across loads
// and is not already taken by another account.
func usernameUid(username string, taken map[uint32]bool) (uint32, bool) {
	h := fnv.New32a()
	h.Write([]byte(username))
	n := h.Sum32() % 59000
	for i := uint32(0); i < 59000; i++ {
		uid := 1000 + (n+i)%59000
		if !taken[uid] {
			taken[uid] = true
			return uid, true
		}
	}
	return 0, false
}

// saveUsers saves users to the JSON file
func (s *FileStore) saveUsers() error {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// Convert map to slice for JSON serialization
	var users []*User
	for _, user := range s.users {
		users = append(users, user)
	}

	data, err := json.MarshalIndent(users, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to serialize users: %w", err)
	}

	if err := os.WriteFile(s.filePath, data, 0600); err != nil {
		return fmt.Errorf("failed to write user store file: %w", err)
	}

	return nil
}

// Authenticate verifies cred for username and returns the corresponding Principal.
func (s *FileStore) Authenticate(ctx context.Context, username string, cred Credential, _ string) (Principal, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.RLock()
	u, ok := s.users[username]
	maxCost := s.maxBcryptCost
	s.mu.RUnlock()

	switch cred.Kind {
	case CredentialPassword:
		if len(cred.Password) == 0 {
			return nil, ErrAuthFailed
		}
		if ok && CheckPassword(u.Password, cred.Password) {
			return NewPrincipal(u), nil
		}
		// Once the store has bcrypt hashes, a failed login that did not run bcrypt
		// (unknown, key-only or plaintext user) must not stand out by being faster.
		if maxCost > 0 && (!ok || bcryptCost(u.Password) == 0) {
			dummyBcryptCompare(maxCost, cred.Password)
		}
		return nil, ErrAuthFailed
	case CredentialPublicKey:
		if !ok || len(cred.PublicKey) == 0 {
			return nil, ErrAuthFailed
		}
		for _, key := range u.PublicKeys {
			if subtle.ConstantTimeCompare([]byte(key), []byte(cred.PublicKey)) == 1 {
				return NewPrincipal(u), nil
			}
		}
		return nil, ErrAuthFailed
	default:
		return nil, ErrAuthFailed
	}
}

// Lookup resolves a Principal by username without verifying a credential.
func (s *FileStore) Lookup(ctx context.Context, username string) (Principal, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	u, err := s.GetUser(username)
	if err != nil {
		return nil, err
	}
	return NewPrincipal(u), nil
}

// GetUser returns a user by username
func (s *FileStore) GetUser(username string) (*User, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	user, ok := s.users[username]
	if !ok {
		return nil, &UserNotFoundError{Username: username}
	}

	return user, nil
}

// SaveUser saves or updates a user
func (s *FileStore) SaveUser(user *User) error {
	s.mu.Lock()
	s.users[user.Username] = user
	s.refreshBcryptCostLocked()
	s.mu.Unlock()

	return s.saveUsers()
}

// DeleteUser removes a user
func (s *FileStore) DeleteUser(username string) error {
	s.mu.Lock()
	_, exists := s.users[username]
	if !exists {
		s.mu.Unlock()
		return &UserNotFoundError{Username: username}
	}

	delete(s.users, username)
	s.refreshBcryptCostLocked()
	s.mu.Unlock()

	return s.saveUsers()
}

// ListUsers returns all usernames
func (s *FileStore) ListUsers() ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	usernames := make([]string, 0, len(s.users))
	for username := range s.users {
		usernames = append(usernames, username)
	}

	return usernames, nil
}

// Reload reloads users from the file, useful for HUP signal handling
func (s *FileStore) Reload() error {
	return s.loadUsers()
}
