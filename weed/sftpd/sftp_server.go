// sftp_server.go
package sftpd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/pkg/sftp"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	filer_pb "github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/security/user"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
)

type SftpServer struct {
	filerAddr                pb.ServerAddress
	grpcDialOption           grpc.DialOption
	dataCenter               string
	filerGroup               string
	user                     *user.User
	principal                user.Principal
	filerSigningKey          []byte
	filerSigningExpiresAfter int
	bucketsDir               string

	downloads *downloads // shared by all sessions

	// sseKeyManager serves the plaintext of SSE-S3 objects when non-nil and
	// configured (from [s3.sse]). It, not the global S3 key manager, decides:
	// S3 in the same process may have loaded a legacy KEK or rejected one.
	sseKeyManager *s3_sse.SSES3KeyManager

	uploadsMu sync.Mutex
	uploads   map[string][]*SeaweedSftpFileWriter
}

// NewSftpServer constructs the server for a concrete User.
func NewSftpServer(filerAddr pb.ServerAddress, grpcDialOption grpc.DialOption, dataCenter, filerGroup string, u *user.User, filerSigningKey []byte, filerSigningExpiresAfter int, bucketsDir string) SftpServer {
	return SftpServer{
		filerAddr:                filerAddr,
		grpcDialOption:           grpcDialOption,
		dataCenter:               dataCenter,
		filerGroup:               filerGroup,
		user:                     u,
		principal:                user.NewPrincipal(u),
		filerSigningKey:          filerSigningKey,
		filerSigningExpiresAfter: filerSigningExpiresAfter,
		bucketsDir:               bucketsDir,
	}
}

// NewSftpServerForPrincipal constructs the server for an authenticated Principal.
func NewSftpServerForPrincipal(filerAddr pb.ServerAddress, grpcDialOption grpc.DialOption, dataCenter, filerGroup string, principal user.Principal, filerSigningKey []byte, filerSigningExpiresAfter int, bucketsDir string) SftpServer {
	return SftpServer{
		filerAddr:                filerAddr,
		grpcDialOption:           grpcDialOption,
		dataCenter:               dataCenter,
		filerGroup:               filerGroup,
		principal:                principal,
		filerSigningKey:          filerSigningKey,
		filerSigningExpiresAfter: filerSigningExpiresAfter,
		bucketsDir:               bucketsDir,
	}
}

func (fs *SftpServer) currentPrincipal() user.Principal {
	if fs.principal != nil {
		return fs.principal
	}
	return user.NewPrincipal(fs.user)
}

func (fs *SftpServer) principalName() string {
	if p := fs.currentPrincipal(); p != nil {
		return p.Name()
	}
	return ""
}

// toAbsolutePath translates a user-relative path to an absolute filer path.
// When a user has HomeDir="/sftp/user", their view of "/" maps to "/sftp/user".
// This implements chroot-like behavior where the user's home directory
// becomes their root.
func (fs *SftpServer) toAbsolutePath(userPath string) (string, error) {
	// util.FullPath would turn invalid bytes into "_" and act on another entry
	if !utf8.ValidString(userPath) {
		return "", fmt.Errorf("%w: path %q is not valid UTF-8", sftp.ErrSSHFxBadMessage, userPath)
	}
	p := fs.currentPrincipal()
	if p == nil {
		return "", errPermissionDenied
	}
	homeDir := p.HomeDir()
	// If user has root as home directory, no translation needed
	if homeDir == "" || homeDir == "/" {
		return path.Clean(userPath), nil
	}

	// Concatenate home directory with user path, then clean to resolve any ".." components
	absPath := path.Join(homeDir, strings.TrimPrefix(userPath, "/"))

	// Security check: ensure the final path is within the home directory.
	// This prevents path traversal attacks like `../..` that could escape the chroot jail.
	if !strings.HasPrefix(absPath, homeDir+"/") && absPath != homeDir {
		return "", fmt.Errorf("path traversal attempt: %s resolves to %s which is outside home dir %s", userPath, absPath, homeDir)
	}

	return absPath, nil
}

// Fileread is invoked for “get” requests.
func (fs *SftpServer) Fileread(req *sftp.Request) (io.ReaderAt, error) {
	return fs.readFile(req)
}

// Filewrite is invoked for “put” requests.
func (fs *SftpServer) Filewrite(req *sftp.Request) (io.WriterAt, error) {
	return fs.newFileWriter(req)
}

// OpenFile is invoked for opens that ask to read and write. Without it
// pkg/sftp gives such an open a write-only handle and serves each read on it
// as a write of the empty read buffer, which overwrites the file with zeros.
// An open that only reads and creates also lands here; on an existing file it
// is a read, as open(2) makes it, and needs no write permission.
func (fs *SftpServer) OpenFile(req *sftp.Request) (sftp.WriterAtReaderAt, error) {
	if flags := req.Pflags(); !flags.Write && !flags.Append && !flags.Trunc && !flags.Excl {
		absPath, err := fs.toAbsolutePath(req.Filepath)
		if err != nil {
			return nil, err
		}
		if _, err := fs.getEntry(absPath); !errors.Is(err, os.ErrNotExist) {
			r, err := fs.readFile(req)
			if err == nil {
				return readOnlyFile{r}, nil
			}
			// A file removed since the lookup fails the read with not-exist,
			// or with the parent's read permission: create it instead.
			if _, lookupErr := fs.getEntry(absPath); !errors.Is(lookupErr, os.ErrNotExist) {
				return nil, err
			}
		}
	}
	w, err := fs.newFileWriter(req)
	if err != nil {
		return nil, err
	}
	return w.(*SeaweedSftpFileWriter), nil
}

type readOnlyFile struct{ io.ReaderAt }

func (readOnlyFile) WriteAt([]byte, int64) (int, error) { return 0, errPermissionDenied }

func (f readOnlyFile) Close() error {
	if c, ok := f.ReaderAt.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// Filecmd handles Remove, Rename, Mkdir, Rmdir, etc.
func (fs *SftpServer) Filecmd(req *sftp.Request) error {
	return fs.dispatchCmd(req)
}

// Filelist handles directory listings.
func (fs *SftpServer) Filelist(req *sftp.Request) (sftp.ListerAt, error) {
	return fs.listDir(req)
}

// EnsureHomeDirectory creates the user's home directory if it doesn't exist
func (fs *SftpServer) EnsureHomeDirectory() error {
	p := fs.currentPrincipal()
	if p == nil || p.HomeDir() == "" {
		return fmt.Errorf("user has no home directory configured")
	}
	homeDir := p.HomeDir()

	glog.V(0).Infof("Ensuring home directory exists for user %s: %s", p.Name(), homeDir)

	// Check if home directory already exists
	entry, err := fs.getEntry(homeDir)
	if err == nil && entry != nil {
		// Directory exists, just ensure proper ownership
		if entry.Attributes.Uid != p.Uid() || entry.Attributes.Gid != p.Gid() {
			dir, _ := util.FullPath(homeDir).DirAndName()
			entry.Attributes.Uid = p.Uid()
			entry.Attributes.Gid = p.Gid()
			return fs.updateEntry(dir, entry, nil)
		}
		return nil
	}

	// Skip permission check for home directory creation
	// This is a special case where we want to create the directory regardless
	dir, name := util.FullPath(homeDir).DirAndName()

	// Create the directory with proper permissions using filer_pb.Mkdir
	err = filer_pb.Mkdir(context.Background(), fs, dir, name, func(entry *filer_pb.Entry) {
		mode := uint32(0700 | os.ModeDir) // Default to private permissions for home dirs
		entry.Attributes.FileMode = mode
		entry.Attributes.Uid = p.Uid()
		entry.Attributes.Gid = p.Gid()
		now := time.Now().Unix()
		entry.Attributes.Crtime = now
		entry.Attributes.Mtime = now
		if entry.Extended == nil {
			entry.Extended = make(map[string][]byte)
		}
		entry.Extended["creator"] = []byte(p.Name())
	})

	if err != nil {
		return fmt.Errorf("failed to create home directory: %w", err)
	}

	glog.V(0).Infof("Successfully created home directory for user %s: %s", p.Name(), homeDir)
	return nil
}
