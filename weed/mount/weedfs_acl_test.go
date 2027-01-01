//go:build linux

package mount

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// plainACL is an access ACL that says what mode says, as the kernel hands it to
// the mount: cp -a sets it on what it copied.
func plainACL(mode uint32) []byte {
	return testACL(0x01, mode>>6&7, 0x04, mode>>3&7, 0x20, mode&7)
}

// bobsACL also names a user, and so has a mask.
func bobsACL(owner, bob, group, mask, others uint32) []byte {
	return testACL(0x01, owner, 0x02, bob, 0x04, group, 0x10, mask, 0x20, others)
}

func testACL(tagsAndPerms ...uint32) []byte {
	acl := binary.LittleEndian.AppendUint32(nil, 2)
	for i := 0; i < len(tagsAndPerms); i += 2 {
		id := uint32(0xffffffff)
		if tagsAndPerms[i] == 0x02 {
			id = 1001
		}
		acl = binary.LittleEndian.AppendUint16(acl, uint16(tagsAndPerms[i]))
		acl = binary.LittleEndian.AppendUint16(acl, uint16(tagsAndPerms[i+1]))
		acl = binary.LittleEndian.AppendUint32(acl, id)
	}
	return acl
}

// aclTest has a file or a directory of this name with inode 42.
type aclTest struct {
	*testing.T
	wfs    *WFS
	fake   *attributeCASFiler
	fh     *FileHandle // of an open file
	header fuse.InHeader
}

// aclTestFiles are the ways to find the file: cp sets the ACL of a file while
// it holds writes that are not stored yet.
var aclTestFiles = []string{"closed", "open", "written", "directory"}

func newACLTest(t *testing.T, file string, mode uint32, kept []byte, edits ...func(*filer_pb.Entry)) *aclTest {
	stored := attributeAppendEntry(1)
	if stored.Attributes.FileMode = mode; file == "directory" {
		stored = &filer_pb.Entry{Name: "file", IsDirectory: true, Extended: stored.Extended,
			Attributes: &filer_pb.FuseAttributes{Inode: 42, FileMode: uint32(os.ModeDir) | mode, Mtime: 10}}
	}
	if kept != nil {
		stored.Extended[accessACLKey] = kept
	}
	for _, edit := range edits {
		edit(stored)
	}
	a := &aclTest{T: t, wfs: newInvalidateTestWFS(t), fake: &attributeCASFiler{entry: stored}, header: fuse.InHeader{NodeId: 42}}
	startFakeFiler(t, a.wfs, a.fake)
	path := util.FullPath("/dir/file")
	a.wfs.inodeToPath.Lookup("/dir", 1, true, false, 0, false)
	a.wfs.inodeToPath.Lookup(path, 1, file == "directory", false, 42, true)
	a.wfs.inodeToPath.MarkChildrenCached("/dir")
	if err := a.wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/dir", proto.Clone(stored).(*filer_pb.Entry)), 1); err != nil {
		t.Fatal(err)
	}
	if file == "closed" || file == "directory" {
		return a
	}
	local := proto.Clone(stored).(*filer_pb.Entry)
	a.wfs.mapPbIdFromFilerToLocal(local)
	a.fh = newFileHandle(a.wfs, 1, 42, local)
	a.fh.RememberPath(path)
	a.wfs.fhMap.inode2fh[42], a.wfs.fhMap.fh2inode[1] = a.fh, 42
	a.fh.dirtyPages.randomWriter.(*ChunkedDirtyPages).saveDataAsChunk = (&flakySave{}).saveDataAsChunk
	t.Cleanup(a.fh.dirtyPages.Destroy)
	a.wfs.option.ConcurrentWriters = 1
	a.wfs.concurrentWriters = util.NewLimitedConcurrentExecutor(1)
	if file == "written" {
		a.write()
	}
	return a
}

func (a *aclTest) write() {
	if _, code := a.wfs.Write(nil, &fuse.WriteIn{InHeader: a.header, Fh: 1, Offset: 256, Size: 4}, []byte("more")); code != fuse.OK {
		a.Errorf("write: %v", code)
	}
}

func (a *aclTest) setACL(acl []byte) fuse.Status {
	return a.wfs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: a.header}, accessACL, acl)
}

func (a *aclTest) chmod(mode uint32) fuse.Status {
	in := &fuse.SetAttrIn{}
	in.InHeader, in.Valid, in.Mode = a.header, fuse.FATTR_MODE, mode
	return a.wfs.SetAttr(nil, in, &fuse.AttrOut{})
}

// want checks the permissions and the ACL, nil for none, that the mount shows,
// and those that are stored once the file is closed.
func (a *aclTest) want(mode uint32, acl []byte) {
	a.Helper()
	out, value, names := &fuse.AttrOut{}, make([]byte, 100), make([]byte, 100)
	if code := a.wfs.GetAttr(nil, &fuse.GetAttrIn{InHeader: a.header}, out); code != fuse.OK || out.Mode&0o7777 != mode {
		a.Errorf("mode %o (%v), want %o", out.Mode&0o7777, code, mode)
	}
	size, code := a.wfs.GetXAttr(nil, &a.header, accessACL, value)
	if value = value[:size]; !bytes.Equal(value, acl) || (code == fuse.ENOATTR) != (acl == nil) {
		a.Errorf("ACL %x (%v), want %x", value, code, acl)
	}
	size, _ = a.wfs.ListXAttr(nil, &a.header, names)
	if listed := strings.Contains(string(names[:size]), accessACL); listed != (acl != nil) || !strings.Contains(string(names[:size]), "user.other") {
		a.Errorf("extended attributes %q, ACL %x", names[:size], acl)
	}
	if a.fh != nil {
		if code := a.wfs.doFlush(context.Background(), a.fh, 1000, 20, false, 0); code != fuse.OK {
			a.Fatalf("flush: %v", code)
		}
	}
	a.fake.mu.Lock()
	defer a.fake.mu.Unlock()
	stored := a.fake.entry
	if got := stored.Attributes.FileMode; got&0o7777 != mode || os.FileMode(got).IsDir() != stored.IsDirectory {
		a.Errorf("stored mode %o, want %o", got, mode)
	}
	if got, found := stored.Extended[accessACLKey]; !bytes.Equal(got, acl) || found != (acl != nil) {
		a.Errorf("stored ACL %x, want %x", got, acl)
	}
	if string(stored.Extended["xattr-user.other"]) != "keep" {
		a.Errorf("stored extended attributes %v", stored.Extended)
	}
	if a.wfs.rootACL.Load() != nil {
		a.Error("the root of the mount has got the ACL")
	}
}

// Setting an access ACL sets the permission bits. cp -a, cp -p, install and mv
// from another file system set them in no other way.
func TestAccessACLSetsPermissions(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mode      uint32
		kept, acl []byte
		want      uint32
		wantsACL  bool
	}{
		{"gives", 0o600, nil, plainACL(0o754), 0o754, false},
		{"takes", 0o666, nil, plainACL(0o640), 0o640, false},
		{"of a set-ID file", 0o6700, nil, plainACL(0o755), 0o6755, false},
		{"of a sticky one", 0o1700, nil, plainACL(0o777), 0o1777, false},
		{"naming a user", 0o600, nil, bobsACL(6, 7, 1, 5, 4), 0o654, true},
		{"for one naming a user", 0o654, bobsACL(6, 7, 1, 5, 4), plainACL(0o640), 0o640, false},
		{"for an old one", 0o600, plainACL(0o644), plainACL(0o640), 0o640, false},
	} {
		for _, file := range aclTestFiles {
			t.Run(tc.name+"/"+file, func(t *testing.T) {
				a := newACLTest(t, file, tc.mode, tc.kept)
				acl := bytes.Clone(tc.acl)
				if code := a.setACL(acl); code != fuse.OK {
					t.Fatalf("set the ACL: %v", code)
				}
				clear(acl) // go-fuse uses the request's buffer again
				if tc.wantsACL {
					acl = tc.acl
				} else {
					acl = nil
				}
				a.want(tc.want, acl)
				if n := a.fake.updates - a.fake.conflicts; n > 1 {
					t.Errorf("%d updates", n)
				}
			})
		}
	}
}

// The new file of a cp is created with the permissions of its ACL.
func TestAccessACLOfAFileNotStoredYet(t *testing.T) {
	a := newACLTest(t, "closed", 0o644, nil)
	fh, inode := openUnpublishedCreate(t, a.wfs, "/dir/new", nil)
	fh.UpdateEntry(func(e *filer_pb.Entry) { e.Attributes.FileMode = 0o600 })
	a.fake.entry, a.header.NodeId = nil, inode
	if code := a.setACL(plainACL(0o644)); code != fuse.OK || a.fake.entry != nil {
		t.Fatalf("set the ACL: %v, stored %v", code, a.fake.entry)
	}
	if code := a.wfs.doFlush(context.Background(), fh, 1000, 20, false, 0); code != fuse.OK {
		t.Fatalf("close: %v", code)
	}
	if e := a.fake.entry; e.GetName() != "new" || e.Attributes.FileMode != 0o644 || len(e.Extended) != 0 || a.fake.updates != 0 {
		t.Fatalf("stored %v after %d updates", e, a.fake.updates)
	}
}

// The kernel goes by the ACL for everyone but the owner: what a chmod takes
// away, the ACL must not go on giving.
func TestChmodChangesTheAccessACL(t *testing.T) {
	for _, tc := range []struct {
		name       string
		kept, want []byte
	}{
		{"naming a user", bobsACL(6, 7, 5, 7, 4), bobsACL(7, 7, 5, 1, 0)},
		{"with only a mask", testACL(0x01, 6, 0x04, 5, 0x10, 7, 0x20, 4), testACL(0x01, 7, 0x04, 5, 0x10, 1, 0x20, 0)},
		{"kept by an older mount", plainACL(0o674), nil},
		{"unreadable", []byte("acl"), []byte("acl")},
	} {
		for _, file := range aclTestFiles {
			t.Run(tc.name+"/"+file, func(t *testing.T) {
				a := newACLTest(t, file, 0o674, bytes.Clone(tc.kept))
				if code := a.chmod(0o2710); code != fuse.OK {
					t.Fatalf("chmod: %v", code)
				}
				a.want(0o2710, tc.want)
			})
		}
	}
}

// An older mount kept an ACL that names nobody and left the permission bits as
// they were. What it takes away does not come back until somebody sets them.
func TestOldAccessACLStays(t *testing.T) {
	for _, file := range aclTestFiles {
		t.Run(file, func(t *testing.T) {
			newACLTest(t, file, 0o644, plainACL(0o600)).want(0o644, plainACL(0o600))
		})
	}
}

// Nor does it with the mode that Linux sends with a chown or a truncate, which clears
// the set-ID bits. A chmod is one of somebody.
func TestOldAccessACLStaysWhenTheSetIDBitsGo(t *testing.T) {
	for _, tc := range []struct {
		name  string
		valid uint32
		want  []byte
	}{
		{"chgrp", fuse.FATTR_GID | fuse.FATTR_MODE, plainACL(0o600)},
		{"truncate", fuse.FATTR_SIZE | fuse.FATTR_MODE, plainACL(0o600)},
		{"chmod", fuse.FATTR_MODE, nil},
	} {
		for _, file := range aclTestFiles[:3] {
			t.Run(tc.name+"/"+file, func(t *testing.T) {
				a := newACLTest(t, file, 0o2664, plainACL(0o600))
				in := &fuse.SetAttrIn{}
				in.InHeader, in.Valid, in.Mode, in.Gid = a.header, tc.valid, 0o664, 2000
				if code := a.wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
					t.Fatalf("setattr: %v", code)
				}
				a.want(0o664, tc.want)
			})
		}
	}
}

// The mode that Linux sends with a chown or a truncate is the one it knows: a peer's
// chmod since stays. TestChmodAfterAWriteToASetIDFileHoldsOverAPeers has the sizes set
// through a handle.
func TestPeersChmodStaysAfterAChownOfASetIDFile(t *testing.T) {
	for name, tc := range map[string]struct {
		files       []string
		valid, want uint32
		wantACL     []byte
	}{
		"chgrp":    {[]string{"closed", "open"}, fuse.FATTR_GID | fuse.FATTR_MODE, 0o600, bobsACL(6, 6, 6, 0, 0)},
		"truncate": {[]string{"closed"}, fuse.FATTR_SIZE | fuse.FATTR_MODE, 0o600, bobsACL(6, 6, 6, 0, 0)},
		"chmod":    {[]string{"closed", "open"}, fuse.FATTR_MODE, 0o666, bobsACL(6, 6, 6, 6, 6)},
	} {
		for _, file := range tc.files {
			t.Run(name+"/"+file, func(t *testing.T) {
				a := newACLTest(t, file, 0o2666, bobsACL(6, 6, 6, 6, 6))
				a.fake.mu.Lock()
				a.fake.entry = proto.Clone(a.fake.entry).(*filer_pb.Entry)
				a.fake.entry.Attributes.FileMode = 0o600
				a.fake.entry.Extended[accessACLKey] = bobsACL(6, 6, 6, 0, 0)
				a.fake.mu.Unlock()
				in := &fuse.SetAttrIn{}
				in.InHeader, in.Valid, in.Mode, in.Gid = a.header, tc.valid, 0o666, 2000
				if code := a.wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
					t.Fatalf("setattr: %v", code)
				}
				a.want(tc.want, tc.wantACL)
			})
		}
	}
}

func TestRemoveAccessACL(t *testing.T) {
	for _, file := range aclTestFiles {
		t.Run(file, func(t *testing.T) {
			a := newACLTest(t, file, 0o654, bobsACL(6, 7, 1, 5, 4))
			if code := a.wfs.RemoveXAttr(nil, &a.header, accessACL); code != fuse.OK {
				t.Fatalf("remove: %v", code)
			}
			a.want(0o654, nil)
			// there is none any more: no error, as from a local file system
			updates := a.fake.updates
			for attr, want := range map[string]fuse.Status{accessACL: fuse.OK, defaultACL: fuse.OK, "user.none": fuse.ENOATTR} {
				if code := a.wfs.RemoveXAttr(nil, &a.header, attr); code != want {
					t.Errorf("remove %s again: %v, want %v", attr, code, want)
				}
			}
			if a.fake.updates != updates {
				t.Errorf("%d updates for nothing", a.fake.updates-updates)
			}
		})
	}
}

// A refused ACL leaves the file as it was.
func TestRefusedAccessACL(t *testing.T) {
	good := plainACL(0o644)
	otherVersion := bytes.Clone(good)
	otherVersion[0] = 3
	for _, tc := range []struct {
		name string
		acl  []byte
		set  func(*WFS)
		want fuse.Status
	}{
		{"empty", nil, nil, fuse.EINVAL},
		{"cut", good[:len(good)-1], nil, fuse.EINVAL},
		{"of another version", otherVersion, nil, fuse.EINVAL},
		{"without the owner", testACL(0x04, 4, 0x20, 4), nil, fuse.EINVAL},
		{"without the group", testACL(0x01, 6, 0x10, 4, 0x20, 4), nil, fuse.EINVAL},
		{"without the others", testACL(0x01, 6, 0x04, 4), nil, fuse.EINVAL},
		{"unchecked by the kernel", good, func(wfs *WFS) { wfs.Init(&fuse.Server{}) }, fuse.Status(syscall.ENOTSUP)},
		{"of a file that is to stay as it is", bobsACL(6, 6, 6, 6, 6), func(wfs *WFS) {
			wfs.FilerConf = filer.NewFilerConf()
			wfs.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/dir/", Worm: proto.Bool(true)})
		}, fuse.EPERM},
	} {
		for _, file := range aclTestFiles {
			t.Run(fmt.Sprintf("%s/%s", tc.name, file), func(t *testing.T) {
				a := newACLTest(t, file, 0o440, nil, func(e *filer_pb.Entry) { e.WormEnforcedAtTsNs = 1 })
				if tc.set != nil {
					tc.set(a.wfs)
				}
				if code := a.setACL(tc.acl); code != tc.want {
					t.Fatalf("got %v, want %v", code, tc.want)
				}
				if a.wfs.FilerConf = nil; a.fake.updates != 0 {
					t.Errorf("%d updates", a.fake.updates)
				}
				a.want(0o440, nil)
			})
		}
	}
}

// A write that arrives while the change is on its way to the filer does not
// have the close undo it.
func TestAccessACLSurvivesAWriteMeanwhile(t *testing.T) {
	for name, change := range map[string]func(*aclTest) fuse.Status{
		"set":   func(a *aclTest) fuse.Status { return a.setACL(bobsACL(7, 7, 5, 1, 0)) },
		"plain": func(a *aclTest) fuse.Status { return a.setACL(plainACL(0o710)) },
		"chmod": func(a *aclTest) fuse.Status { return a.chmod(0o710) },
	} {
		t.Run(name, func(t *testing.T) {
			a := newACLTest(t, "open", 0o674, bobsACL(6, 7, 5, 7, 4))
			a.fake.beforeUpdate = func(n int, _ *filer_pb.Entry) {
				if n == 1 {
					a.write()
				}
			}
			if code := change(a); code != fuse.OK {
				t.Fatal(code)
			}
			if a.fake.beforeUpdate = nil; name == "plain" {
				a.want(0o710, nil)
			} else {
				a.want(0o710, bobsACL(7, 7, 5, 1, 0))
			}
			if a.fake.entry.Attributes.FileSize != 260 {
				t.Errorf("stored %d bytes, want 260", a.fake.entry.Attributes.FileSize)
			}
		})
	}
}

// A peer changes the file before a flush stores what was changed here. The ACL
// has to go with the permission bits then, and to keep out whom either of the
// two changes, one made after the other, keeps out.
func TestAccessACLAndAPeersChange(t *testing.T) {
	shortFilerRetry(t)
	kept, another := bobsACL(6, 7, 5, 7, 4), bobsACL(6, 4, 4, 6, 5) // go with 674 and 665
	chmod := func(mode uint32) func(*aclTest) fuse.Status {
		return func(a *aclTest) fuse.Status { return a.chmod(mode) }
	}
	set := func(acl []byte) func(*aclTest) fuse.Status {
		return func(a *aclTest) fuse.Status { return a.setACL(acl) }
	}
	remove := func(a *aclTest) fuse.Status { return a.wfs.RemoveXAttr(nil, &a.header, accessACL) }
	setOther := func(a *aclTest) fuse.Status {
		return a.wfs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: a.header}, "user.other", []byte("keep"))
	}
	for _, tc := range []struct {
		name      string
		mode      uint32
		acl       []byte
		here      func(*aclTest) fuse.Status
		peersMode uint32
		peersACL  []byte
		want      uint32
		wantACL   []byte
	}{
		{"chmod", 0o674, kept, chmod(0o710), 0o674, kept, 0o710, bobsACL(7, 7, 5, 1, 0)},
		{"chmod, the peer set an ACL", 0o644, nil, chmod(0o710), 0o674, kept, 0o710, bobsACL(7, 7, 5, 1, 0)},
		{"chmod, the peer set another", 0o674, kept, chmod(0o710), 0o665, another, 0o710, bobsACL(7, 4, 4, 1, 0)},
		{"chmod, the peer removed it", 0o674, kept, chmod(0o710), 0o674, nil, 0o710, nil},
		{"chmod of one an older mount kept, the peer set another", 0o644, plainACL(0o600), chmod(0o660), 0o674, bobsACL(6, 7, 4, 7, 4), 0o660, bobsACL(6, 7, 4, 6, 0)},
		{"chmod to the same of one an older mount kept, the peer set another", 0o644, plainACL(0o600), chmod(0o644), 0o644, bobsACL(6, 6, 0, 0, 0), 0o644, bobsACL(6, 6, 0, 4, 4)},
		{"chmod of one an older mount kept", 0o644, plainACL(0o600), chmod(0o640), 0o644, plainACL(0o600), 0o640, nil},
		{"chmod to the same of one an older mount kept", 0o644, plainACL(0o600), chmod(0o644), 0o644, plainACL(0o600), 0o644, nil},
		{"removed one an older mount kept, the peer set another", 0o644, plainACL(0o600), remove, 0o674, kept, 0o674, nil},
		{"removed one an older mount kept", 0o644, plainACL(0o600), remove, 0o644, plainACL(0o600), 0o644, nil},
		{"chmod to the same, not yet in the ACL", 0o644, kept, chmod(0o644), 0o644, kept, 0o644, bobsACL(6, 7, 5, 4, 4)},
		{"set, with the same mode, the peer's chmod", 0o664, nil, set(bobsACL(6, 6, 4, 6, 4)), 0o640, nil, 0o664, bobsACL(6, 6, 4, 6, 4)},
		{"set again, the peer set another", 0o674, kept, set(kept), 0o665, another, 0o674, kept},
		{"set to name nobody, the peer's does", 0o640, nil, set(plainACL(0o640)), 0o674, kept, 0o640, nil},
		{"removed, the peer's chmod", 0o674, kept, remove, 0o640, bobsACL(6, 7, 5, 4, 0), 0o640, nil},
		{"removed, the peer set another", 0o674, kept, remove, 0o665, another, 0o665, nil},
		{"only written, the peer's is an older mount", 0o600, nil, nil, 0o600, kept, 0o600, kept},
		{"another attribute, the peer's is an older mount", 0o600, nil, setOther, 0o600, kept, 0o600, kept},
	} {
		flushes := []string{"append", "merge", "event and merge"}
		if tc.here != nil {
			flushes = append(flushes, "append and merge") // nothing is left to merge without
		}
		if tc.name == "set again, the peer set another" {
			flushes = append(flushes, "append, read later") // takes a second
		}
		for _, flush := range flushes {
			t.Run(tc.name+"/"+flush, func(t *testing.T) {
				wfs, fh, fake := newAppendFlush(t, strings.HasPrefix(flush, "append"))
				wfs.option.ConcurrentWriteMerge = true
				give := func(e *filer_pb.Entry, mode uint32, acl []byte) {
					e.Attributes.FileMode = syscall.S_IFREG | mode
					if e.Extended = nil; acl != nil {
						e.Extended = map[string][]byte{accessACLKey: bytes.Clone(acl)}
					}
				}
				base := proto.Clone(fh.baseEntry.Load()).(*filer_pb.Entry)
				give(base, tc.mode, tc.acl)
				fh.setAuthoritativeBase(base)
				fh.UpdateEntry(func(e *filer_pb.Entry) { give(e, tc.mode, tc.acl) })
				if tc.here != nil {
					if code := tc.here(&aclTest{T: t, wfs: wfs, header: fuse.InHeader{NodeId: fh.inode}}); code != fuse.OK {
						t.Fatalf("change: %v", code)
					}
				}
				change := func(mode uint32, acl []byte) {
					fake.mu.Lock()
					defer fake.mu.Unlock()
					give(fake.stored, mode, acl)
				}
				change(tc.peersMode, tc.peersACL)
				switch flush {
				case "append, read later":
					fake.bareReply = true
					fake.failLookups.Store(true)
					if code := flushAppendHandle(wfs, fh); code != fuse.EIO {
						t.Fatalf("close that cannot read the file: %v", code)
					}
					fake.failLookups.Store(false)
				case "append and merge": // the peer's change comes between the two
					change(tc.mode, tc.acl)
					fake.afterAppend = func() {
						change(tc.peersMode, tc.peersACL)
						peerAppends(fake)
					}
				case "event and merge":
					wfs.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: "/dir/file", Entry: fake.entry(), TsNs: 6000})
					if fh.baseEntry.Load() == base {
						t.Fatal("the event has not come through")
					}
					peerAppends(fake)
				}
				if code := flushAppendHandle(wfs, fh); code != fuse.OK {
					t.Fatalf("close: %v", code)
				}
				for where, e := range map[string]*filer_pb.Entry{"stored": fake.entry(), "shown": fh.GetEntry().GetEntry()} {
					if got, found := e.Extended[accessACLKey]; e.Attributes.FileMode&0o7777 != tc.want || !bytes.Equal(got, tc.wantACL) || found != (tc.wantACL != nil) {
						t.Errorf("%s: mode %o, ACL %x, want %o, %x", where, e.Attributes.FileMode, got, tc.want, tc.wantACL)
					}
				}
				if strings.HasSuffix(flush, "merge") && fake.creates.Load() < 2 {
					t.Error("no flush was refused")
				}
			})
		}
	}
}

// A link of an open file answers with the permission bits that were set through
// the handle, also if the ACL has set those that the file had.
func TestLinkOfAFileWithAnAccessACLSet(t *testing.T) {
	a := newACLTest(t, "written", 0o640, nil)
	if code := a.setACL(plainACL(0o640)); code != fuse.OK {
		t.Fatal(code)
	}
	linked := proto.Clone(a.fake.entry).(*filer_pb.Entry)
	linked.Attributes.FileMode = 0o600 // a peer's chmod, which the next flush goes over
	out := &fuse.EntryOut{}
	if a.wfs.outputLinkedHandle(out, 42, a.fh, linked); out.Mode&0o7777 != 0o640 {
		t.Errorf("mode %o, want 640", out.Mode&0o7777)
	}
}

// A write that clears the set-ID bits is not a chmod: what an ACL that an older
// mount kept takes away does not come back.
func TestOldAccessACLStaysAfterAWriteToASetIDFile(t *testing.T) {
	wfs, fh, _ := newAppendFlush(t, false)
	base := proto.Clone(fh.baseEntry.Load()).(*filer_pb.Entry)
	base.Attributes.FileMode = syscall.S_IFREG | 0o6744
	base.Extended = map[string][]byte{accessACLKey: plainACL(0o600)}
	stored, local := proto.Clone(base).(*filer_pb.Entry), proto.Clone(base).(*filer_pb.Entry)
	local.Attributes.FileMode &^= 0o6000
	merged, ok := wfs.mergeOwnContent(stored, base, local, local, baseMark{base: base, truncatedTo: -1})
	if !ok || merged.Attributes.FileMode&0o7777 != 0o744 || !bytes.Equal(merged.Extended[accessACLKey], plainACL(0o600)) {
		t.Fatalf("merged %v: mode %o, ACL %x", ok, merged.GetAttributes().GetFileMode(), merged.GetExtended()[accessACLKey])
	}
}

// A write that clears the set-ID bits does not undo a peer's chmod, nor what it
// took from the ACL.
func TestPeersChmodStaysAfterAWriteToASetIDFile(t *testing.T) {
	shortFilerRetry(t)
	for _, tc := range []struct {
		name            string
		event           bool
		acl, peers      []byte
		peersMode, want uint32
	}{
		{"flush", false, nil, nil, 0o6600, 0o600},
		{"flush, ACL", false, bobsACL(6, 7, 7, 7, 4), bobsACL(6, 7, 7, 0, 0), 0o600, 0o600},
		{"event first, ACL", true, bobsACL(6, 7, 7, 7, 4), bobsACL(6, 7, 7, 0, 0), 0o600, 0o600},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fh, fake := newAppendFlush(t, false)
			wfs.option.ConcurrentWriteMerge = true
			give := func(e *filer_pb.Entry, mode uint32, acl []byte) {
				e.Attributes.FileMode = syscall.S_IFREG | mode
				if e.Extended = nil; acl != nil {
					e.Extended = map[string][]byte{accessACLKey: bytes.Clone(acl)}
				}
			}
			base := proto.Clone(fh.baseEntry.Load()).(*filer_pb.Entry)
			give(base, 0o6774, tc.acl)
			fh.setAuthoritativeBase(base)
			fh.UpdateEntry(func(e *filer_pb.Entry) { give(e, 0o774, tc.acl) })
			fake.mu.Lock()
			give(fake.stored, tc.peersMode, tc.peers)
			fake.mu.Unlock()
			if tc.event {
				wfs.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: "/dir/file", Entry: fake.entry(), TsNs: 6000})
				if fh.baseEntry.Load() == base {
					t.Fatal("the event has not come through")
				}
			}
			if code := flushAppendHandle(wfs, fh); code != fuse.OK {
				t.Fatalf("close: %v", code)
			}
			if e := fake.entry(); e.Attributes.FileMode&0o7777 != tc.want || !bytes.Equal(e.Extended[accessACLKey], tc.peers) {
				t.Errorf("stored mode %o, ACL %x, want %o, %x", e.Attributes.FileMode, e.Extended[accessACLKey], tc.want, tc.peers)
			}
		})
	}
}

// A chmod through a handle whose write cleared the set-ID bits is no such write: it
// holds over what a peer has set. A chown or a truncate that clears them is one.
func TestChmodAfterAWriteToASetIDFileHoldsOverAPeers(t *testing.T) {
	shortFilerRetry(t)
	for _, tc := range []struct {
		name       string
		event      bool
		valid      uint32
		base       uint32
		acl, peers []byte
		want       uint32
		wantACL    []byte
	}{
		{"chmod", false, fuse.FATTR_MODE, 0o2644, nil, nil, 0o644, nil},
		{"chmod, event first", true, fuse.FATTR_MODE, 0o2644, nil, nil, 0o644, nil},
		{"chmod, ACL", false, fuse.FATTR_MODE, 0o2644, bobsACL(6, 6, 4, 4, 4), bobsACL(6, 6, 6, 6, 6), 0o644, bobsACL(6, 6, 6, 4, 4)},
		{"chmod, ACL, event first", true, fuse.FATTR_MODE, 0o2644, bobsACL(6, 6, 4, 4, 4), bobsACL(6, 6, 6, 6, 6), 0o644, bobsACL(6, 6, 6, 4, 4)},
		{"chmod to the mode it had", false, fuse.FATTR_MODE, 0o644, nil, nil, 0o644, nil},
		{"chown", false, fuse.FATTR_UID, 0o2644, nil, nil, 0o666, nil},
		{"chown, mode sent with it", false, fuse.FATTR_UID | fuse.FATTR_MODE, 0o2644, nil, nil, 0o666, nil},
		{"truncate, mode sent with it", false, fuse.FATTR_SIZE | fuse.FATTR_MODE, 0o2644, nil, nil, 0o666, nil},
		{"ftruncate, mode sent with it", false, fuse.FATTR_SIZE | fuse.FATTR_FH | fuse.FATTR_MODE, 0o2644, nil, nil, 0o666, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, fh, fake := newAppendFlush(t, false)
			wfs.option.ConcurrentWriteMerge = true
			give := func(e *filer_pb.Entry, mode uint32, acl []byte) {
				e.Attributes.FileMode = syscall.S_IFREG | mode
				if e.Extended = nil; acl != nil {
					e.Extended = map[string][]byte{accessACLKey: bytes.Clone(acl)}
				}
			}
			base := proto.Clone(fh.baseEntry.Load()).(*filer_pb.Entry)
			give(base, tc.base, tc.acl)
			fh.setAuthoritativeBase(base)
			fh.UpdateEntry(func(e *filer_pb.Entry) { give(e, tc.base&0o777, tc.acl) })
			fake.mu.Lock()
			give(fake.stored, 0o666, tc.peers)
			fake.mu.Unlock()
			in := &fuse.SetAttrIn{}
			in.NodeId, in.Fh, in.Valid, in.Mode, in.Size = fh.inode, uint64(fh.fh), tc.valid, 0o644, filer.FileSize(fh.GetEntry().GetEntry())
			if code := wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
				t.Fatalf("setattr: %v", code)
			}
			if tc.event {
				wfs.invalidateOpenFileHandle(meta_cache.EntryInvalidation{Path: "/dir/file", Entry: fake.entry(), TsNs: 6000})
				if fh.baseEntry.Load() == base {
					t.Fatal("the event has not come through")
				}
			}
			if code := flushAppendHandle(wfs, fh); code != fuse.OK {
				t.Fatalf("close: %v", code)
			}
			if e := fake.entry(); e.Attributes.FileMode&0o7777 != tc.want || !bytes.Equal(e.Extended[accessACLKey], tc.wantACL) {
				t.Errorf("stored mode %o, ACL %x, want %o, %x", e.Attributes.FileMode, e.Extended[accessACLKey], tc.want, tc.wantACL)
			}
		})
	}
}

// A link made here between an ACL and the flush that stores it does not have a
// peer's change undo the ACL.
func TestAccessACLSurvivesALinkMeanwhile(t *testing.T) {
	shortFilerRetry(t)
	wfs, fh, fake := newAppendFlush(t, false)
	wfs.option.ConcurrentWriteMerge = true
	named := bobsACL(6, 7, 5, 7, 4)
	if code := (&aclTest{T: t, wfs: wfs, header: fuse.InHeader{NodeId: fh.inode}}).setACL(named); code != fuse.OK {
		t.Fatal(code)
	}
	linked := proto.Clone(fh.baseEntry.Load()).(*filer_pb.Entry)
	linked.HardLinkId, linked.HardLinkCounter = []byte("link"), 2
	fh.adoptLinkChange(linked, 0, 0)
	if len(fh.baseEntry.Load().HardLinkId) == 0 {
		t.Fatal("the link was not adopted")
	}
	fake.mu.Lock()
	fake.stored = proto.Clone(linked).(*filer_pb.Entry)
	fake.stored.Attributes.FileMode = syscall.S_IFREG | 0o600
	fake.mu.Unlock()
	if code := flushAppendHandle(wfs, fh); code != fuse.OK {
		t.Fatalf("close: %v", code)
	}
	if e := fake.entry(); e.Attributes.FileMode&0o7777 != 0o674 || !bytes.Equal(e.Extended[accessACLKey], named) {
		t.Fatalf("stored mode %o, ACL %x", e.Attributes.FileMode, e.Extended[accessACLKey])
	}
}

// Another client has made a file at this name since the open, and an ACL was set on one of
// the two: whom it admits may not be whom the other file did. The create stays refused.
func TestNewFileDoesNotGoOnWithOneOfAnotherACL(t *testing.T) {
	shortFilerRetry(t)
	made := func(mode uint32, acl []byte) *filer_pb.Entry {
		return peerLog(func(e *filer_pb.Entry) {
			if e.Attributes.FileMode = mode; acl != nil {
				e.Extended = map[string][]byte{accessACLKey: acl}
			}
		})
	}
	for _, tc := range []struct {
		name    string
		peer    *filer_pb.Entry
		flags   uint32
		records [][]byte
		set     []byte
	}{
		{"an append to a file with an ACL", made(0o644, bobsACL(6, 4, 0, 4, 4)), newLogFlags, [][]byte{ownRecord}, nil},
		{"an append after an ACL was set here", made(0o644, nil), newLogFlags, [][]byte{ownRecord}, plainACL(0o644)},
		{"nothing written, over a file with an ACL", made(0o600, bobsACL(6, 6, 0, 0, 0)), syscall.O_CREAT | syscall.O_WRONLY, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			fake := attachAppendFiler(t, wfs)
			fake.stored = proto.Clone(tc.peer).(*filer_pb.Entry)
			fh := openNewLog(t, wfs, tc.flags, tc.records...)
			if tc.set != nil {
				if code := wfs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: fuse.InHeader{NodeId: fh.inode}}, accessACL, tc.set); code != fuse.OK {
					t.Fatal(code)
				}
			}
			if code := flushNewLog(wfs, fh); code != fuse.EIO {
				t.Fatalf("flush = %v, want EIO", code)
			}
			if got := fake.entry(); !proto.Equal(got, tc.peer) {
				t.Fatalf("stored %v, want what was there: %v", got, tc.peer)
			}
			wantStillACreate(t, fh, len(tc.records)*len(ownRecord))
		})
	}
}

// The entry of the mount's root is made up from what the mount remembers.
func TestAccessACLOfTheMountRoot(t *testing.T) {
	a := newACLTest(t, "directory", 0o755, nil)
	a.header.NodeId, a.fake.entry.Name = 1, ""
	a.wfs.option.FilerMountRootPath = "/"
	a.wfs.option.MountMode = os.ModeDir | 0o1777 // the stored directory is not sticky
	refused := func(change func() fuse.Status) func() fuse.Status {
		return func() fuse.Status {
			a.fake.updateErr = status.Error(codes.PermissionDenied, "refused")
			defer func() { a.fake.updateErr = nil }()
			if code := change(); code != fuse.EACCES {
				t.Errorf("got %v, want it refused", code)
			}
			return fuse.OK
		}
	}
	set := func(acl []byte) func() fuse.Status {
		return func() fuse.Status {
			acl := bytes.Clone(acl)
			defer clear(acl) // as go-fuse uses it again
			return a.setACL(acl)
		}
	}
	remove := func() fuse.Status { return a.wfs.RemoveXAttr(nil, &a.header, accessACL) }
	named := bobsACL(7, 7, 5, 7, 0)
	for _, step := range []struct {
		name   string
		do     func() fuse.Status
		mode   uint32
		acl    []byte
		stored []byte
	}{
		{"plain ACL", set(plainACL(0o750)), 0o1750, nil, nil},
		{"ACL naming a user, refused", refused(set(named)), 0o1750, nil, nil},
		{"ACL naming a user", set(named), 0o1770, named, named},
		{"removed, refused", refused(remove), 0o1770, named, named},
		{"chmod", func() fuse.Status { return a.chmod(0o710) }, 0o710, bobsACL(7, 7, 5, 1, 0), bobsACL(7, 7, 5, 1, 0)},
		{"removed", remove, 0o710, nil, nil},
		{"another", set(bobsACL(7, 5, 5, 5, 5)), 0o755, bobsACL(7, 5, 5, 5, 5), bobsACL(7, 5, 5, 5, 5)},
		{"plain again", set(plainACL(0o700)), 0o700, nil, nil},
		{"named again", set(named), 0o770, named, named},
		// The next mount does not know of it: a chmod does not bring it back.
		{"mounted again", func() fuse.Status { a.wfs.rootACL.Store(nil); return a.chmod(0o750) }, 0o750, nil, bobsACL(7, 7, 5, 5, 0)},
	} {
		if code := step.do(); code != fuse.OK {
			t.Fatalf("%s: %v", step.name, code)
		}
		entry, _, code := a.wfs.maybeLoadEntry(context.Background(), "/")
		if code != fuse.OK || entry.Attributes.FileMode != uint32(os.ModeDir)|step.mode || !bytes.Equal(entry.Extended[accessACLKey], step.acl) {
			t.Errorf("%s: mode %o, ACL %x (%v), want %o, %x", step.name, entry.GetAttributes().GetFileMode(), entry.GetExtended()[accessACLKey], code, step.mode, step.acl)
		}
		value := make([]byte, 100)
		if size, code := a.wfs.GetXAttr(nil, &a.header, accessACL, value); !bytes.Equal(value[:size], step.acl) || (code == fuse.ENOATTR) != (step.acl == nil) {
			t.Errorf("%s: ACL %x (%v), want %x", step.name, value[:size], code, step.acl)
		}
		if step.name == "chmod" && !bytes.Equal(*a.wfs.rootACL.Load(), named) {
			t.Error("what the mount remembers was changed, while others may read it")
		}
		if stored := a.fake.entry; stored.Attributes.FileMode&0o7777 != step.mode&0o777 || !bytes.Equal(stored.Extended[accessACLKey], step.stored) {
			t.Errorf("%s: stored mode %o, ACL %x, want %o, %x", step.name, stored.Attributes.FileMode, stored.Extended[accessACLKey], step.mode&0o777, step.stored)
		}
	}
}

// A mount that takes over the live one goes on with the ACL of the root.
func TestHandoverCarriesTheAccessACLOfTheRoot(t *testing.T) {
	src, dst := newHandoverWFS(t), newHandoverWFS(t)
	src.option.MountMode, dst.option.MountMode = os.ModeDir|0o755, os.ModeDir|0o755
	src.keepRootACL(bobsACL(7, 7, 5, 7, 0))
	src.option.MountMode = os.ModeDir | 0o710 // a chmod since
	if err := dst.ImportHandoverState(bytes.NewReader(exportToBytes(t, src))); err != nil {
		t.Fatal(err)
	}
	entry, _, _ := dst.maybeLoadEntry(context.Background(), "/")
	if want := bobsACL(7, 7, 5, 1, 0); entry.Attributes.FileMode != uint32(os.ModeDir)|0o710 || !bytes.Equal(entry.Extended[accessACLKey], want) {
		t.Fatalf("mode %o, ACL %x, want 710, %x", entry.Attributes.FileMode, entry.Extended[accessACLKey], want)
	}
}

// The time that a directory shows since a name was made in it is stored with
// the ACL, whose own time hides it.
func TestAccessACLKeepsTheTimeOfADirectory(t *testing.T) {
	a := newACLTest(t, "directory", 0o700, nil)
	a.wfs.setDirMtime(42, time.Unix(100, 5))
	if code := a.setACL(plainACL(0o755)); code != fuse.OK {
		t.Fatal(code)
	}
	if e := a.fake.entry.Attributes; e.Mtime != 100 || e.MtimeNs != 5 || e.Ctime <= 100 {
		t.Fatalf("stored mtime %d.%d, ctime %d", e.Mtime, e.MtimeNs, e.Ctime)
	}
}

// The same when the directory is final and the ACL leaves its permissions.
func TestAccessACLKeepsTheTimeOfAFinalDirectory(t *testing.T) {
	a := newACLTest(t, "directory", 0o555, nil, func(e *filer_pb.Entry) { e.WormEnforcedAtTsNs = 1 })
	a.wfs.FilerConf = filer.NewFilerConf()
	a.wfs.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/dir/", Worm: proto.Bool(true)})
	a.wfs.setDirMtime(42, time.Unix(100, 5))
	if code := a.setACL(plainACL(0o555)); code != fuse.OK {
		t.Fatal(code)
	}
	if e := a.fake.entry.Attributes; e.Mtime != 100 || e.MtimeNs != 5 || e.Ctime <= 100 {
		t.Fatalf("stored mtime %d.%d, ctime %d", e.Mtime, e.MtimeNs, e.Ctime)
	}
}

// In a write-once folder a file is final once nobody may write it, whichever
// way the permissions are taken away. They stay then, but the file still gets an
// ACL that goes with them: tar --acls sets it after them.
func TestAccessACLMakesAFileFinal(t *testing.T) {
	for _, file := range []string{"closed", "open"} {
		a := newACLTest(t, file, 0o644, nil)
		a.wfs.FilerConf = filer.NewFilerConf()
		a.wfs.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/dir/", Worm: proto.Bool(true)})
		if code := a.setACL(plainACL(0o444)); code != fuse.OK || a.fake.entry.WormEnforcedAtTsNs == 0 {
			t.Errorf("%s: %v, final since %d", file, code, a.fake.entry.WormEnforcedAtTsNs)
		}
		named := bobsACL(4, 7, 5, 4, 4)
		final := proto.Clone(a.fake.entry).(*filer_pb.Entry)
		final.Attributes.Ctime = 10
		if code := a.wfs.applyAccessACL("/dir/file", 42, named, final); code != fuse.OK || final.Attributes.Ctime == 10 {
			t.Errorf("%s: %v, ctime %d after an ACL that keeps the mode", file, code, final.Attributes.Ctime)
		}
		for _, tc := range []struct {
			acl, want []byte
			code      fuse.Status
		}{{named, named, fuse.OK}, {bobsACL(4, 7, 5, 6, 4), named, fuse.EPERM}, {plainACL(0o444), nil, fuse.OK}} {
			if code := a.setACL(tc.acl); code != tc.code || !bytes.Equal(a.fake.entry.Extended[accessACLKey], tc.want) || a.fake.entry.Attributes.FileMode != 0o444 {
				t.Errorf("%s: %v, ACL %x, mode %o, want %v, %x", file, code, a.fake.entry.Extended[accessACLKey], a.fake.entry.Attributes.FileMode, tc.code, tc.want)
			}
		}
	}
}
