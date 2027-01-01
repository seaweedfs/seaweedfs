package mount

import (
	"bytes"
	"encoding/binary"
	"os"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Linux hands ACLs to a file system as extended attributes with these names.
// The kernel checks who may set one and goes by it when it checks permissions,
// but leaves the permission bits to a FUSE file system: setting an access ACL
// has to set them too, and a chmod has to change the ACL.
const (
	accessACL    = "system.posix_acl_access"
	defaultACL   = "system.posix_acl_default"
	accessACLKey = "xattr-" + accessACL // in the entry
)

// minimalACLSize is the size of an access ACL that names no user and no group.
// It says no more than the permission bits, so like a local file system the
// mount does not keep it.
const minimalACLSize = 4 + 3*8

// aclPermissions returns the bytes of an access ACL that hold what the
// permission bits say of the owner, the group and everyone else. Those of the
// group are the mask's if there is one, the most that a group or a named user
// gets.
//
// An ACL is a version, 2, and entries of a tag and permissions, 16 bits each,
// and the user or group named, 32 bits, all of them little endian.
func aclPermissions(acl []byte) (perms [3][]byte, ok bool) {
	if len(acl)%8 != 4 || binary.LittleEndian.Uint32(acl) != 2 {
		return perms, false
	}
	var mask []byte
	for e := acl[4:]; len(e) > 0; e = e[8:] {
		switch perm := e[2:4]; binary.LittleEndian.Uint16(e) {
		case 0x01: // ACL_USER_OBJ
			perms[0] = perm
		case 0x04: // ACL_GROUP_OBJ
			perms[1] = perm
		case 0x10: // ACL_MASK
			mask = perm
		case 0x20: // ACL_OTHER
			perms[2] = perm
		}
	}
	ok = perms[0] != nil && perms[1] != nil && perms[2] != nil
	if mask != nil {
		perms[1] = mask
	}
	return perms, ok
}

// aclMode returns the permission bits that go with an access ACL.
func aclMode(acl []byte) (mode uint32, ok bool) {
	perms, ok := aclPermissions(acl)
	if ok {
		mode = uint32(perms[0][0])<<6 | uint32(perms[1][0])<<3 | uint32(perms[2][0])
	}
	return mode, ok
}

// applyAccessACL gives entry the access ACL acl, as a local file system does:
// it sets the permission bits and is kept only if it says more than they do.
func (wfs *WFS) applyAccessACL(path util.FullPath, inode uint64, acl []byte, entry *filer_pb.Entry) fuse.Status {
	mode, ok := aclMode(acl)
	if !ok {
		return fuse.EINVAL
	}
	mode |= entry.Attributes.FileMode & 0o7000
	// tar and install set the permission bits first. In a write-once folder
	// that may make the file final: the bits stay then, but an ACL that goes
	// with them is taken, as other extended attributes are.
	final, _ := wfs.wormEnforcedForEntry(path, entry)
	if !final || mode != entry.Attributes.FileMode&0o7777 {
		chmod := aclChmod(inode)
		chmod.Mode = mode
		wfs.keepDirMtime(inode, entry)
		chmod.NodeId = 0 // keepRootACL sets those of the root
		if code := wfs.applySetAttr(path, chmod, entry); code != fuse.OK {
			return code
		}
	} else {
		stampCtime(entry)
	}
	if len(acl) == minimalACLSize {
		delete(entry.Extended, accessACLKey)
	} else {
		if entry.Extended == nil {
			entry.Extended = make(map[string][]byte)
		}
		entry.Extended[accessACLKey] = bytes.Clone(acl) // the request's buffer is used again
	}
	return fuse.OK
}

// keepRootACL gives the mount's root an access ACL that the filer has taken.
// maybeLoadEntry makes up the root's entry: like the permission bits, the ACL
// lasts as long as the mount.
func (wfs *WFS) keepRootACL(acl []byte) {
	mode, _ := aclMode(acl)
	wfs.option.MountMode = wfs.option.MountMode&^0o777 | os.FileMode(mode)
	acl = bytes.Clone(acl)
	wfs.rootACL.Store(&acl)
}

// aclChmod is the chmod that comes with an access ACL, without its mode.
func aclChmod(inode uint64) *fuse.SetAttrIn {
	chmod := &fuse.SetAttrIn{}
	chmod.NodeId, chmod.Valid = inode, fuse.FATTR_MODE
	return chmod
}

// chmodACL has the access ACL kept with entry say what the permission bits do
// after a chmod, or the kernel would go on granting what the chmod took away.
func chmodACL(entry *filer_pb.Entry) {
	kept, found := entry.Extended[accessACLKey]
	if !found {
		return
	}
	if len(kept) == minimalACLSize {
		delete(entry.Extended, accessACLKey) // an older mount kept it
		return
	}
	acl := bytes.Clone(kept) // which copies of the entry share
	if perms, ok := aclPermissions(acl); ok {
		for i, perm := range perms {
			perm[0] = byte(entry.Attributes.FileMode>>(6-3*i)) & 7
		}
		entry.Extended[accessACLKey] = acl
	}
}

// mergeAccessACL gives merged the access ACL that goes with its permission
// bits. It has what local, the handle's entry, changed over base, and otherwise
// what is stored. An ACL set through the handle (aclSet) counts as it was set,
// with its permission bits. Without one, and unless it was removed (aclRemoved),
// local has the ACL of base, changed by a chmod at most: the stored one takes its
// place and gets the chmod.
func mergeAccessACL(merged, stored, base, local *filer_pb.Entry, mark baseMark) {
	if mark.aclSet {
		merged.Attributes.FileMode = local.GetAttributes().GetFileMode()
		retainXAttr(merged, local, accessACLKey)
		return
	}
	acl, kept := local.GetExtended()[accessACLKey]
	was := base.GetExtended()[accessACLKey]
	if !kept && !mark.aclRemoved && len(was) == minimalACLSize {
		// A chmod dropped the one an older mount kept. Another one is a peer's.
		if kept = !bytes.Equal(stored.GetExtended()[accessACLKey], was); !kept {
			delete(merged.Extended, accessACLKey)
		}
	}
	if kept {
		retainXAttr(merged, stored, accessACLKey)
	}
	if (merged.Attributes.FileMode^stored.GetAttributes().GetFileMode())&0o777 != 0 || kept && !bytes.Equal(acl, was) {
		chmodACL(merged)
	}
}

// retainXAttr gives live the value acked has for key, or none.
func retainXAttr(live, acked *filer_pb.Entry, key string) {
	value, found := acked.Extended[key]
	if !found {
		delete(live.Extended, key)
		return
	}
	if live.Extended == nil {
		live.Extended = make(map[string][]byte)
	}
	live.Extended[key] = bytes.Clone(value)
}
