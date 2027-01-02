package sftpd

import (
	"fmt"
	"os"
	stdpath "path"
	"slices"
	"strings"

	"github.com/pkg/sftp"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security/user"
)

// Permission constants for clarity and consistency. They alias the user
// package so SFTP and WebDAV agree on permission names.
const (
	PermRead      = user.PermRead
	PermWrite     = user.PermWrite
	PermExecute   = user.PermExecute
	PermList      = user.PermList
	PermDelete    = user.PermDelete
	PermMkdir     = user.PermMkdir
	PermTraverse  = user.PermTraverse
	PermAll       = user.PermAll
	PermAdmin     = user.PermAdmin
	PermReadWrite = user.PermReadWrite
)

// errPermissionDenied is os.ErrPermission that clients also see as
// SSH_FX_PERMISSION_DENIED. pkg/sftp maps only syscall errors to that status
// and answers a bare os.ErrPermission with SSH_FX_FAILURE.
var errPermissionDenied error = permissionDenied{}

type permissionDenied struct{}

func (permissionDenied) Error() string { return os.ErrPermission.Error() }

func (permissionDenied) Unwrap() []error {
	return []error{os.ErrPermission, sftp.ErrSSHFxPermissionDenied}
}

// Entry represents a filesystem entry with attributes
type Entry struct {
	IsDirectory bool
	Attributes  *EntryAttributes
	IsSymlink   bool   // Added to track symlinks
	Target      string // For symlinks, stores the target path
}

// EntryAttributes contains file attributes
type EntryAttributes struct {
	Uid           uint32
	Gid           uint32
	FileMode      uint32
	SymlinkTarget string
}

// PermissionError represents a permission-related error

// CheckFilePermission verifies if a user has the required permission on a path
// It first checks if the path is in the user's home directory with explicit permissions.
// If not, it falls back to Unix permission checking followed by explicit permission checking.
// Parameters:
//   - user: The user requesting access
//   - path: The filesystem path to check
//   - perm: The permission being requested (read, write, execute, etc.)
//
// Returns:
//   - nil if permission is granted, error otherwise
func (fs *SftpServer) CheckFilePermission(path string, perm string) error {

	p := fs.currentPrincipal()
	if p == nil {
		glog.V(0).Infof("permission denied. No user associated with the SftpServer.")
		return errPermissionDenied
	}

	entry, err := fs.getEntry(path)
	if err != nil {
		// A path that doesn't exist needs the permission on its parent
		// directory, and from a rule that names the path itself: another
		// user may create it before the caller acts on it.
		if err == os.ErrNotExist {
			parentPath := stdpath.Dir(path)
			if parentPath == path {
				return errPermissionDenied
			}
			if err := fs.checkBackslashRule(path, perm, false); err != nil {
				return err
			}
			if !p.Superuser() && matchingAclPrefix(p, path) != matchingAclPrefix(p, parentPath) && !p.Allowed(path, perm, false) {
				glog.V(0).Infof("permission denied for user %s on absent path %s for permission %s", p.Name(), path, perm)
				return errPermissionDenied
			}
			return fs.CheckFilePermission(parentPath, perm)
		}
		return fmt.Errorf("failed to get entry for path %s: %w", path, err)
	}

	// Handle symlinks by resolving them
	if target := entry.Attributes.GetSymlinkTarget(); target != "" && !entry.IsDirectory {
		link := entry
		entry, err = fs.getEntry(target)
		if err != nil {
			// only who may use the link learns where it points
			if denied := fs.checkEntryPermission(path, link, perm); denied != nil {
				return denied
			}
			return fmt.Errorf("failed to get entry for resolved path %s: %w", target, err)
		}
	}
	return fs.checkEntryPermission(path, entry, perm)
}

// checkEntryPermission is CheckFilePermission for an entry already looked up
// at path, so a caller can decide on the same entry it then acts on. A
// symlink is judged as itself.
func (fs *SftpServer) checkEntryPermission(path string, entry *filer_pb.Entry, perm string) error {
	p := fs.currentPrincipal()
	if p == nil {
		glog.V(0).Infof("permission denied. No user associated with the SftpServer.")
		return errPermissionDenied
	}

	// Special case: root user always has permission
	if p.Superuser() {
		return nil
	}
	if err := fs.checkBackslashRule(path, perm, entry.IsDirectory); err != nil {
		return err
	}

	// Check if path is within user's home directory and has explicit permissions
	if isPathInPrincipalHome(p, path) {
		// Check if user has explicit permissions for this path
		if p.Allowed(path, perm, entry.IsDirectory) {
			return nil
		}
	} else {
		// For paths outside home directory or without explicit home permissions,
		// check UNIX-style perms first
		isOwner := p.Uid() == entry.Attributes.Uid
		isGroup := p.Gid() == entry.Attributes.Gid
		mode := os.FileMode(entry.Attributes.FileMode)

		if HasUnixPermission(isOwner, isGroup, mode, entry.IsDirectory, perm) {
			return nil
		}

		// Then check explicit ACLs
		if p.Allowed(path, perm, entry.IsDirectory) {
			return nil
		}
	}
	glog.V(0).Infof("permission denied for user %s on path %s for permission %s", p.Name(), path, perm)
	return errPermissionDenied
}

// backslashRuleAllows holds a name with "\" to the rule for the path it spells
// with "/": the remote of a mounted directory may store the file there.
func backslashRuleAllows(p user.Principal, path, perm string, isDir bool) bool {
	if p.Superuser() || !strings.Contains(path, `\`) {
		return true
	}
	// A "\" that the matching rule itself spells out is meant literally.
	rule := matchingAclPrefix(p, path)
	rest := slashPath(path[len(rule):])
	// With ".." the rule would depend on where the directory of the name is.
	if slices.Contains(strings.Split(rest, "/"), "..") {
		return false
	}
	slashed := stdpath.Clean(rule + rest)
	return matchingAclPrefix(p, slashed) == rule || p.Allowed(slashed, perm, isDir)
}

func slashPath(path string) string { return strings.ReplaceAll(path, `\`, "/") }

func (fs *SftpServer) checkBackslashRule(path string, perm string, isDir bool) error {
	p := fs.currentPrincipal()
	if p == nil {
		return errPermissionDenied
	}
	if backslashRuleAllows(p, path, perm, isDir) {
		return nil
	}
	glog.V(0).Infof("permission denied for user %s on path %s for permission %s: the rule for %s applies", p.Name(), path, perm, slashPath(path))
	return errPermissionDenied
}

// pathWithin reports whether candidate is base itself or a descendant of base,
// on path-component boundaries so /a does not match /a-sibling.
func pathWithin(base, candidate string) bool {
	return user.PathWithin(base, candidate)
}

func isPathInPrincipalHome(p user.Principal, path string) bool {
	if p == nil || p.HomeDir() == "" {
		return true
	}
	return pathWithin(p.HomeDir(), path)
}

// isPathInHomeDirectory checks if a path is in the user's home directory
func isPathInHomeDirectory(u *user.User, path string) bool {
	return isPathInPrincipalHome(user.NewPrincipal(u), path)
}

// HasUnixPermission checks if the user has the required Unix permission
// Uses bit masks for clarity and maintainability
func HasUnixPermission(isOwner, isGroup bool, fileMode os.FileMode, isDirectory bool, requiredPerm string) bool {
	const (
		ownerRead  = 0400
		ownerWrite = 0200
		ownerExec  = 0100
		groupRead  = 0040
		groupWrite = 0020
		groupExec  = 0010
		otherRead  = 0004
		otherWrite = 0002
		otherExec  = 0001
	)

	// Check read permission
	hasRead := (isOwner && (fileMode&ownerRead != 0)) ||
		(isGroup && (fileMode&groupRead != 0)) ||
		(fileMode&otherRead != 0)

	// Check write permission
	hasWrite := (isOwner && (fileMode&ownerWrite != 0)) ||
		(isGroup && (fileMode&groupWrite != 0)) ||
		(fileMode&otherWrite != 0)

	// Check execute permission
	hasExec := (isOwner && (fileMode&ownerExec != 0)) ||
		(isGroup && (fileMode&groupExec != 0)) ||
		(fileMode&otherExec != 0)

	switch requiredPerm {
	case PermRead:
		return hasRead
	case PermWrite:
		return hasWrite
	case PermExecute:
		return hasExec
	case PermList:
		if isDirectory {
			return hasRead && hasExec
		}
		return hasRead
	case PermDelete:
		return hasWrite
	case PermMkdir:
		return isDirectory && hasWrite
	case PermTraverse:
		return isDirectory && hasExec
	case PermReadWrite:
		return hasRead && hasWrite
	case PermAll, PermAdmin:
		return hasRead && hasWrite && hasExec
	}
	return false
}

// HasExplicitPermission checks if the user has explicit permission from user config
func HasExplicitPermission(u *user.User, filepath, requiredPerm string, isDirectory bool) bool {
	return u.HasPermission(filepath, requiredPerm, isDirectory)
}
