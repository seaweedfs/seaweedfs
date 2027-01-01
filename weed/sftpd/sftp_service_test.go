package sftpd

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/pem"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/pkg/sftp"
	"github.com/seaweedfs/seaweedfs/weed/security/user"
	"github.com/seaweedfs/seaweedfs/weed/sftpd/auth"
	"golang.org/x/crypto/ssh"
)

// TestHandleSSHConnectionUsesPrincipal drives the real network login path
// (SFTPService.handleSSHConnection -> NewSftpServer, where fs.user is nil)
// with both an SFTP Stat and an md5sum exec request.
func TestHandleSSHConnectionUsesPrincipal(t *testing.T) {
	base := newExecTestServer(t)

	usersFile := filepath.Join(t.TempDir(), "users.json")
	const usersJSON = `[
		{
			"Username": "alice",
			"Password": "s3cret",
			"HomeDir": "/home/alice",
			"Uid": 1000,
			"Gid": 1000,
			"Permissions": {
				"/home/alice": ["read", "list"]
			}
		}
	]`
	if err := os.WriteFile(usersFile, []byte(usersJSON), 0600); err != nil {
		t.Fatal(err)
	}
	store, err := user.NewFileStore(usersFile)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	mgr, err := auth.NewManager(store, []string{"password"}, "")
	if err != nil {
		t.Fatalf("auth.NewManager: %v", err)
	}

	_, hostPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	hostSigner, err := ssh.NewSignerFromKey(hostPriv)
	if err != nil {
		t.Fatal(err)
	}

	serverCfg := mgr.GetSSHServerConfig()
	serverCfg.AddHostKey(hostSigner)

	svc := &SFTPService{
		options: SFTPServiceOptions{
			Filer:          base.filerAddr,
			GrpcDialOption: base.grpcDialOption,
			LoginGraceTime: 5 * time.Second,
		},
		userStore:   store,
		authManager: mgr,
		downloads:   base.downloads,
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		svc.handleSSHConnection(conn, serverCfg)
	}()

	client, err := ssh.Dial("tcp", ln.Addr().String(), &ssh.ClientConfig{
		User:            "alice",
		Auth:            []ssh.AuthMethod{ssh.Password("s3cret")},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
		Timeout:         5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ssh.Dial: %v", err)
	}
	defer func() {
		_ = client.Close()
		<-done
	}()

	// Exercise SFTP subsystem (Stat inside alice's home).
	sftpClient, err := sftp.NewClient(client)
	if err != nil {
		t.Fatalf("sftp.NewClient: %v", err)
	}
	fi, err := sftpClient.Stat("/sum")
	if err != nil {
		t.Fatalf("sftp Stat(/sum): %v", err)
	}
	if fi.Size() != 3 {
		t.Fatalf("Stat(/sum) size = %d, want 3", fi.Size())
	}
	if err := sftpClient.Close(); err != nil {
		t.Fatalf("sftp close: %v", err)
	}

	// Exercise exec channel (md5sum exercises principalName / hashTurn).
	sess, err := client.NewSession()
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	out, err := sess.CombinedOutput("md5sum /sum")
	_ = sess.Close()
	if err != nil {
		t.Fatalf("md5sum exec failed: %v (output: %s)", err, out)
	}
	if !strings.HasPrefix(string(out), "abcd  /sum") {
		t.Fatalf("md5sum output = %q, want prefix %q", string(out), "abcd  /sum")
	}
}

type failingListener struct {
	net.Listener
	errs []error
}

func (l *failingListener) Addr() net.Addr { return &net.TCPAddr{} }

func (l *failingListener) Accept() (net.Conn, error) {
	err := l.errs[0]
	l.errs = l.errs[1:]
	return nil, &net.OpError{Op: "accept", Net: "tcp", Err: err}
}

func TestServeGoesOnWhenItIsOutOfFiles(t *testing.T) {
	_, hostPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	block, err := ssh.MarshalPrivateKey(hostPriv, "")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	hostKey := filepath.Join(dir, "host_key")
	if err := os.WriteFile(hostKey, pem.EncodeToMemory(block), 0600); err != nil {
		t.Fatal(err)
	}
	service := NewSFTPService(&SFTPServiceOptions{SshPrivateKey: hostKey, UserStoreFile: filepath.Join(dir, "users.json")})

	listener := &failingListener{errs: []error{os.NewSyscallError("accept4", syscall.EMFILE), net.ErrClosed}}
	if err := service.Serve(listener); !errors.Is(err, net.ErrClosed) {
		t.Errorf("Serve ended with %v, want it to go on until the listener is closed", err)
	}
}
