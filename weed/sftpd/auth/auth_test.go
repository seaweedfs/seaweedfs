package auth

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/security/user"
	"golang.org/x/crypto/ssh"
)

// When both "publickey" and "certificate" are enabled, certificate auth takes
// over the public-key channel: plain keys are rejected, certs are accepted, and
// password auth stays independently wired.
func TestManager_CertificateTakesOverPublicKeyChannel(t *testing.T) {
	env := newTestEnv(t)
	store := newStubStore("alice")

	mgr, err := NewManager(store, []string{"password", "publickey", "certificate"}, env.caKeyFile)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	cfg := mgr.GetSSHServerConfig()
	if cfg.PasswordCallback == nil {
		t.Fatal("expected password callback to stay wired")
	}
	if cfg.PublicKeyCallback == nil {
		t.Fatal("expected public-key callback")
	}

	// Plain public key is rejected by the certificate authenticator.
	if _, err := cfg.PublicKeyCallback(&fakeConnMetadata{user: "alice"}, env.userSigner.PublicKey()); err == nil {
		t.Fatal("expected plain public key to be rejected")
	} else if !strings.Contains(err.Error(), "public key without certificate") {
		t.Fatalf("expected certificate-channel rejection, got %v", err)
	}

	// A valid cert is accepted.
	cert := env.signCert(t, ssh.UserCert, []string{"alice"},
		time.Now().Add(-time.Minute), time.Now().Add(time.Hour))
	perms, err := cfg.PublicKeyCallback(&fakeConnMetadata{user: "alice"}, cert)
	if err != nil {
		t.Fatalf("expected cert to be accepted: %v", err)
	}
	if perms.Extensions["username"] != "alice" {
		t.Fatalf("expected username extension alice, got %q", perms.Extensions["username"])
	}
}

// Without "certificate", the public-key channel keeps plain public-key auth.
func TestManager_PublicKeyOnlyChannel(t *testing.T) {
	mgr, err := NewManager(newStubStore("alice"), []string{"publickey"}, "")
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	cfg := mgr.GetSSHServerConfig()
	if cfg.PublicKeyCallback == nil {
		t.Fatal("expected public-key callback")
	}

	env := newTestEnv(t)
	// Routes to plain public-key auth (stub store has no registered key), which
	// fails with a different error than the certificate channel would.
	_, err = cfg.PublicKeyCallback(&fakeConnMetadata{user: "alice"}, env.userSigner.PublicKey())
	if err == nil {
		t.Fatal("expected authentication failure")
	}
	if strings.Contains(err.Error(), "without certificate") {
		t.Fatalf("certificate auth should not be wired, got %v", err)
	}
}

// Enabling certificate auth without a CA keys file is a hard configuration error.
func TestManager_CertificateRequiresCAFile(t *testing.T) {
	if _, err := NewManager(newStubStore(), []string{"certificate"}, ""); err == nil {
		t.Fatal("expected error when certificate auth enabled without CA keys file")
	}
}

type authOnlyStore struct{}

func (authOnlyStore) Authenticate(context.Context, string, user.Credential, string) (user.Principal, error) {
	return nil, user.ErrAuthFailed
}

// Certificate auth must fail closed at startup when the store does not
// implement LookupStore.
func TestManager_CertificateRequiresLookupStore(t *testing.T) {
	env := newTestEnv(t)
	if _, err := NewManager(authOnlyStore{}, []string{"certificate"}, env.caKeyFile); err == nil {
		t.Fatal("expected error when certificate auth uses a store without LookupStore")
	}
}

// recordingStore records every Authenticate call (including clientIP) and
// delegates matching to a map of users with passwords and public keys.
type recordingStore struct {
	mu     sync.Mutex
	users  map[string]*user.User
	lastIP string
}

func (s *recordingStore) Authenticate(_ context.Context, username string, cred user.Credential, clientIP string) (user.Principal, error) {
	s.mu.Lock()
	s.lastIP = clientIP
	u, ok := s.users[username]
	s.mu.Unlock()
	if !ok {
		return nil, user.ErrAuthFailed
	}
	switch cred.Kind {
	case user.CredentialPassword:
		if user.CheckPassword(u.Password, cred.Password) {
			return user.NewPrincipal(u), nil
		}
	case user.CredentialPublicKey:
		for _, k := range u.PublicKeys {
			if k == cred.PublicKey {
				return user.NewPrincipal(u), nil
			}
		}
	}
	return nil, user.ErrAuthFailed
}

func (s *recordingStore) Lookup(_ context.Context, username string) (user.Principal, error) {
	s.mu.Lock()
	u, ok := s.users[username]
	s.mu.Unlock()
	if !ok {
		return nil, &user.UserNotFoundError{Username: username}
	}
	return user.NewPrincipal(u), nil
}

func newTestSigner(t *testing.T) ssh.Signer {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate ed25519 key: %v", err)
	}
	signer, err := ssh.NewSignerFromKey(priv)
	if err != nil {
		t.Fatalf("new signer: %v", err)
	}
	return signer
}

func runSSHHandshake(t *testing.T, serverCfg *ssh.ServerConfig, username string, authMethod ssh.AuthMethod) user.Principal {
	t.Helper()
	serverCfg.AddHostKey(newTestSigner(t))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	type serverResult struct {
		principal user.Principal
		err       error
	}
	resCh := make(chan serverResult, 1)
	go func() {
		raw, err := ln.Accept()
		if err != nil {
			resCh <- serverResult{err: err}
			return
		}
		defer raw.Close()
		sConn, chans, reqs, err := ssh.NewServerConn(raw, serverCfg)
		if err != nil {
			resCh <- serverResult{err: err}
			return
		}
		go ssh.DiscardRequests(reqs)
		go func() {
			for ch := range chans {
				_ = ch.Reject(ssh.Prohibited, "test")
			}
		}()
		p := PrincipalFromPermissions(sConn.Permissions)
		_ = sConn.Close()
		resCh <- serverResult{principal: p}
	}()

	clientCfg := &ssh.ClientConfig{
		User:            username,
		Auth:            []ssh.AuthMethod{authMethod},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
		Timeout:         5 * time.Second,
	}
	c, err := ssh.Dial("tcp", ln.Addr().String(), clientCfg)
	if err != nil {
		t.Fatalf("ssh.Dial: %v", err)
	}
	_ = c.Close()

	res := <-resCh
	if res.err != nil {
		t.Fatalf("server handshake: %v", res.err)
	}
	return res.principal
}

func TestManager_HandshakeCapturesPrincipalAcrossMethods(t *testing.T) {
	if PrincipalFromPermissions(nil) != nil {
		t.Fatal("PrincipalFromPermissions(nil) != nil")
	}

	env := newTestEnv(t)
	otherSigner := newTestSigner(t)
	aliceSigner := newTestSigner(t)

	store := &recordingStore{
		users: map[string]*user.User{
			"alice": {
				Username:   "alice",
				Password:   "s3cret",
				HomeDir:    "/home/alice",
				PublicKeys: []string{string(aliceSigner.PublicKey().Marshal())},
			},
		},
	}

	t.Run("password", func(t *testing.T) {
		mgr, err := NewManager(store, []string{"password"}, "")
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		p := runSSHHandshake(t, mgr.GetSSHServerConfig(), "alice", ssh.Password("s3cret"))
		if p == nil || p.Name() != "alice" || p.HomeDir() != "/home/alice" {
			t.Fatalf("password principal = %v, want alice (/home/alice)", p)
		}
		store.mu.Lock()
		ip := store.lastIP
		store.mu.Unlock()
		if ip != "127.0.0.1" {
			t.Fatalf("clientIP = %q, want 127.0.0.1", ip)
		}
	})

	t.Run("publickey_with_unmatched_probe_first", func(t *testing.T) {
		mgr, err := NewManager(store, []string{"publickey"}, "")
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		// Client offers otherSigner first (rejected), then authenticates with aliceSigner.
		p := runSSHHandshake(t, mgr.GetSSHServerConfig(), "alice", ssh.PublicKeys(otherSigner, aliceSigner))
		if p == nil || p.Name() != "alice" || p.HomeDir() != "/home/alice" {
			t.Fatalf("publickey principal = %v, want alice (/home/alice)", p)
		}
		store.mu.Lock()
		ip := store.lastIP
		store.mu.Unlock()
		if ip != "127.0.0.1" {
			t.Fatalf("clientIP = %q, want 127.0.0.1", ip)
		}
	})

	t.Run("certificate", func(t *testing.T) {
		mgr, err := NewManager(store, []string{"certificate"}, env.caKeyFile)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		cert := env.signCert(t, ssh.UserCert, []string{"alice"},
			time.Now().Add(-time.Minute), time.Now().Add(time.Hour))
		certSigner, err := ssh.NewCertSigner(cert, env.userSigner)
		if err != nil {
			t.Fatalf("NewCertSigner: %v", err)
		}
		p := runSSHHandshake(t, mgr.GetSSHServerConfig(), "alice", ssh.PublicKeys(certSigner))
		if p == nil || p.Name() != "alice" || p.HomeDir() != "/home/alice" {
			t.Fatalf("certificate principal = %v, want alice (/home/alice)", p)
		}
	})
}
