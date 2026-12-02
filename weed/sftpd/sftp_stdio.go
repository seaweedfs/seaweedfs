package sftpd

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/pkg/sftp"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/sftpd/user"
)

// StdioUser picks the account for an SFTP session on stdin/stdout, where
// sshd has already authenticated username. With a user store the user must
// be in it, and its home and permissions apply. Without one the session gets
// the whole filer, as the process's own filer access already allows.
//
// The session runs as the logged-in OS user, so that user must be able to
// read the store. Only usernames, homes and permissions are needed: sshd
// does the authentication, so this store should hold no passwords or keys,
// and can then be shared with the sshd users' group (for example 0640).
func StdioUser(userStoreFile, username string, uid, gid uint32) (*user.User, error) {
	if userStoreFile == "" {
		return &user.User{
			Username:    username,
			HomeDir:     "/",
			Uid:         uid,
			Gid:         gid,
			Permissions: map[string][]string{"/": {PermAll}},
		}, nil
	}
	f, err := os.Open(userStoreFile)
	if err != nil {
		if errors.Is(err, os.ErrPermission) {
			return nil, fmt.Errorf("user store %s is not readable by %s; with -stdio, use a store without passwords or keys that the SSH users can read", userStoreFile, username)
		}
		return nil, fmt.Errorf("user store: %w", err)
	}
	f.Close()
	store, err := user.NewFileStore(userStoreFile)
	if err != nil {
		return nil, fmt.Errorf("user store: %w", err)
	}
	u, err := store.GetUser(username)
	if err != nil {
		return nil, fmt.Errorf("user %q is not in %s", username, userStoreFile)
	}
	return u, nil
}

// ServeStdio serves one SFTP session for u on rw, normally the stdin and
// stdout sshd gives a Subsystem command. Nothing else may write to stdout.
func ServeStdio(options *SFTPServiceOptions, u *user.User, rw io.ReadWriteCloser) error {
	fs := NewSftpServer(
		options.Filer,
		options.GrpcDialOption,
		options.DataCenter,
		options.FilerGroup,
		u,
		options.FilerSigningKey,
		options.FilerSigningExpiresAfter,
		options.BucketsDir,
	)
	if u.HomeDir != "/" {
		if err := fs.EnsureHomeDirectory(); err != nil {
			glog.Errorf("Failed to ensure home directory for user %s: %v", u.Username, err)
		}
	}
	server := sftp.NewRequestServer(rw, sftp.Handlers{
		FileGet:  &fs,
		FilePut:  &fs,
		FileCmd:  &fs,
		FileList: &fs,
	}, sftp.WithStartDirectory("/"))
	defer server.Close()
	if err := server.Serve(); err != nil && err != io.EOF {
		return err
	}
	return nil
}

// Stdio joins stdin and stdout into one stream
type Stdio struct{}

func (Stdio) Read(p []byte) (int, error)  { return os.Stdin.Read(p) }
func (Stdio) Write(p []byte) (int, error) { return os.Stdout.Write(p) }
func (Stdio) Close() error {
	_ = os.Stdin.Close()
	return os.Stdout.Close()
}
