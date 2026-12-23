package user

import (
	"path"
	"slices"
	"strings"
)

// Permission names used in User.Permissions. They are shared by every
// front end that authorizes against a user store (SFTP, WebDAV).
const (
	PermRead      = "read"
	PermWrite     = "write"
	PermExecute   = "execute"
	PermList      = "list"
	PermDelete    = "delete"
	PermMkdir     = "mkdir"
	PermTraverse  = "traverse"
	PermAll       = "*"
	PermAdmin     = "admin"
	PermReadWrite = "readwrite"
)

// IsSuperuser reports whether the user bypasses explicit permission checks.
// This matches the SFTP server's long-standing behaviour: the "root" account
// and any account with Uid 0 may do anything inside the tree it can reach.
func (u *User) IsSuperuser() bool {
	return u != nil && (u.Username == "root" || u.Uid == 0)
}

// PathWithin reports whether candidate is base itself or a descendant of base,
// on path-component boundaries so /a does not match /a-sibling.
func PathWithin(base, candidate string) bool {
	base = path.Clean(base)
	candidate = path.Clean(candidate)
	if base == "/" {
		return strings.HasPrefix(candidate, "/")
	}
	return candidate == base || strings.HasPrefix(candidate, base+"/")
}

// HasPermission reports whether the user's explicit Permissions grant
// requiredPerm on filepath. The most specific (longest) configured path that
// contains filepath decides; a less specific entry is never consulted. If
// multiple keys normalize to that same path, every one of them must grant
// requiredPerm so resolution is deterministic and fails closed.
func (u *User) HasPermission(filepath, requiredPerm string, isDirectory bool) bool {
	if u == nil {
		return false
	}
	bestLen := 0
	for p := range u.Permissions {
		cleaned := path.Clean(p)
		if PathWithin(cleaned, filepath) && len(cleaned) > bestLen {
			bestLen = len(cleaned)
		}
	}
	if bestLen == 0 {
		return false
	}

	for p, userPerms := range u.Permissions {
		cleaned := path.Clean(p)
		if PathWithin(cleaned, filepath) && len(cleaned) == bestLen {
			if !permsGrant(userPerms, requiredPerm, isDirectory) {
				return false
			}
		}
	}
	return true
}

func permsGrant(perms []string, requiredPerm string, isDirectory bool) bool {
	if slices.Contains(perms, PermAdmin) {
		return true
	}

	// list on a directory implies the right to traverse it
	if isDirectory && requiredPerm == PermExecute && slices.Contains(perms, PermList) {
		return true
	}

	for _, perm := range perms {
		if perm == requiredPerm || perm == PermAll {
			return true
		}
		if perm == PermReadWrite && (requiredPerm == PermRead || requiredPerm == PermWrite) {
			return true
		}
		if isDirectory && perm == PermList && requiredPerm == PermRead {
			return true
		}
		if isDirectory && perm == PermTraverse && requiredPerm == PermExecute {
			return true
		}
	}

	return false
}
