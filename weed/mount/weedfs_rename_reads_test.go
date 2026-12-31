//go:build !freebsd

package mount

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func (s *renameRaceFiler) ListEntries(r *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if s.listing != nil {
		s.listing()
	}
	var page []*filer_pb.Entry
	s.mu.Lock()
	for p, entry := range s.entries {
		if dir, name := p.DirAndName(); dir == r.Directory && (name > r.StartFromFileName || r.InclusiveStartFrom && name == r.StartFromFileName) {
			page = append(page, proto.Clone(entry).(*filer_pb.Entry))
		}
	}
	s.mu.Unlock()
	slices.SortFunc(page, func(a, b *filer_pb.Entry) int {
		if a.Name < b.Name {
			return -1
		}
		return 1
	})
	if len(page) > int(r.Limit) {
		page = page[:r.Limit]
	}
	for _, entry := range page {
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry, SnapshotTsNs: time.Now().UnixNano()}); err != nil {
			return err
		}
	}
	return nil
}

// addRenameRaceFile stores a file no handle is open on, which the kernel has
// looked up.
func addRenameRaceFile(wfs *WFS, fake *renameRaceFiler, p util.FullPath, entry *filer_pb.Entry) (inode uint64) {
	fake.mu.Lock()
	defer fake.mu.Unlock()
	inode = uint64(1000 + len(fake.entries))
	entry.Name = p.Name()
	entry.Attributes.Uid, entry.Attributes.Gid, entry.Attributes.Mtime, entry.Attributes.Crtime, entry.Attributes.Inode = 123, 456, 1, 1, inode
	fake.entries[p] = entry
	return wfs.inodeToPath.Lookup(p, 1, false, false, inode, true)
}

// listedPlus takes the entries of a listing, a few for each reply, as the kernel
// takes them of READDIRPLUS.
type listedPlus struct {
	round  int
	names  []string
	nodes  []*fuse.EntryOut
	offset uint64
	taken  func() // runs once an entry is in the reply, if set
}

func (s *listedPlus) AddEntry(fuse.DirEntry) bool { return false }
func (s *listedPlus) TakesLookupRef() bool        { return true }
func (s *listedPlus) AddEntryPlus(entry fuse.DirEntry) *fuse.EntryOut {
	if s.round == 5 {
		return nil
	}
	s.round, s.offset = s.round+1, entry.Off
	out := &fuse.EntryOut{}
	if entry.Name != "." && entry.Name != ".." {
		s.names, s.nodes = append(s.names, entry.Name), append(s.nodes, out)
		if s.taken != nil {
			s.taken()
		}
	}
	return out
}

// read asks for the next reply, or for all of them, and returns the status of
// the last one.
func (s *listedPlus) read(wfs *WFS, dirInode uint64, dhid DirectoryHandleId, all bool) (st fuse.Status) {
	for s.round = 1; st == fuse.OK && s.round > 0; {
		s.round = 0
		st = wfs.doReadDirectory(context.Background(), &fuse.ReadIn{
			InHeader: fuse.InHeader{NodeId: dirInode}, Fh: uint64(dhid), Offset: s.offset, Size: 1 << 20}, s, true)
		if !all {
			break
		}
	}
	return st
}

// The filer has a directory under its new name before the mount does. What a
// program asks in between of the directory it has open, and of what is in it,
// is found all the same.
func TestRequestsInADirectoryTheFilerHasMoved(t *testing.T) {
	type nodes struct{ dir, file, link uint64 }
	for name, request := range map[string]func(wfs *WFS, in func(inode uint64) fuse.InHeader, n nodes) (string, fuse.Status){
		"attributes of the directory": func(wfs *WFS, in func(uint64) fuse.InHeader, n nodes) (string, fuse.Status) {
			out := &fuse.AttrOut{}
			st := wfs.GetAttr(nil, &fuse.GetAttrIn{InHeader: in(n.dir)}, out)
			return fmt.Sprint(out.Attr.IsDir()), st
		},
		"attributes of a file": func(wfs *WFS, in func(uint64) fuse.InHeader, n nodes) (string, fuse.Status) {
			out := &fuse.AttrOut{}
			st := wfs.GetAttr(nil, &fuse.GetAttrIn{InHeader: in(n.file)}, out)
			return fmt.Sprint(out.Attr.IsRegular()), st
		},
		"access": func(wfs *WFS, in func(uint64) fuse.InHeader, n nodes) (string, fuse.Status) {
			return "true", wfs.Access(nil, &fuse.AccessIn{InHeader: in(n.file), Mask: fuse.R_OK})
		},
		"an extended attribute": func(wfs *WFS, in func(uint64) fuse.InHeader, n nodes) (string, fuse.Status) {
			header, value := in(n.file), make([]byte, 16)
			size, st := wfs.GetXAttr(nil, &header, "user.step", value)
			return fmt.Sprint(string(value[:size]) == "7"), st
		},
		"the names of extended attributes": func(wfs *WFS, in func(uint64) fuse.InHeader, n nodes) (string, fuse.Status) {
			header, names := in(n.file), make([]byte, 16)
			size, st := wfs.ListXAttr(nil, &header, names)
			return fmt.Sprint(string(names[:size]) == "user.step\x00"), st
		},
		"the target of a link": func(wfs *WFS, in func(uint64) fuse.InHeader, n nodes) (string, fuse.Status) {
			header := in(n.link)
			target, st := wfs.Readlink(nil, &header)
			return fmt.Sprint(string(target) == "notes"), st
		},
		"a listing": func(wfs *WFS, in func(uint64) fuse.InHeader, n nodes) (string, fuse.Status) {
			dhid, _ := wfs.AcquireDirectoryHandle()
			listed := &listedPlus{}
			st := listed.read(wfs, n.dir, dhid, true)
			return fmt.Sprint(slices.Equal(listed.names, []string{"latest", "model.bin", "notes"})), st
		},
	} {
		t.Run(name, func(t *testing.T) {
			wfs, fake, dirInode, runInode, _ := newRenameCommitWFS(t)
			n := nodes{dir: runInode}
			n.file = addRenameRaceFile(wfs, fake, "/checkpoints/run/notes", &filer_pb.Entry{
				Attributes: &filer_pb.FuseAttributes{FileMode: 0o644}, Extended: map[string][]byte{XATTR_PREFIX + "user.step": []byte("7")}})
			n.link = addRenameRaceFile(wfs, fake, "/checkpoints/run/latest", &filer_pb.Entry{
				Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeSymlink | 0o777), SymlinkTarget: "notes"}})
			type answer struct {
				right string
				st    fuse.Status
			}
			answered := make(chan answer, 1)
			fake.moved = func() {
				go func() {
					right, st := request(wfs, func(inode uint64) fuse.InHeader {
						return fuse.InHeader{NodeId: inode, Caller: fuse.Caller{Owner: fuse.Owner{Uid: 123, Gid: 456}}}
					}, n)
					answered <- answer{right, st}
				}()
				time.Sleep(50 * time.Millisecond)
			}
			if st := renameFile(wfs, dirInode, dirInode, "run", "run.done"); st != fuse.OK {
				t.Fatalf("Rename = %v, want OK", st)
			}
			select {
			case got := <-answered:
				if got.st != fuse.OK || got.right != "true" {
					t.Errorf("answered %v, the right thing: %s", got.st, got.right)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("no answer after the rename")
			}
		})
	}
}

// awaitRenameOf returns once a rename waits for the directory, or has it.
func awaitRenameOf(wfs *WFS, dir util.FullPath) {
	for {
		lock, free := wfs.dirRenameTable().TryAcquireLock("test", dir, util.SharedLock)
		if !free {
			return
		}
		wfs.dirRenameTable().ReleaseLock(dir, lock)
		time.Sleep(time.Millisecond)
	}
}

// A rename waits for the listing of the directory a request is about to read
// from the filer: moved meanwhile, its files would be missing from it.
func TestRenameWaitsForAListingOfTheDirectory(t *testing.T) {
	wfs, fake, dirInode, runInode, _ := newRenameCommitWFS(t)
	renamed, moved := make(chan fuse.Status, 1), make(chan bool, 1)
	fake.moved = func() { moved <- true }
	var started atomic.Bool
	fake.listing = func() {
		if !started.CompareAndSwap(false, true) {
			return
		}
		if lock, free := wfs.dirRenameTable().TryAcquireLock("test", "/checkpoints/run", util.ExclusiveLock); free {
			wfs.dirRenameTable().ReleaseLock("/checkpoints/run", lock)
			t.Error("a rename of the directory would not wait for the listing")
		}
		go func() { renamed <- renameFile(wfs, dirInode, dirInode, "run", "run.done") }()
		awaitRenameOf(wfs, "/checkpoints/run")
		select {
		case <-moved:
		case <-time.After(50 * time.Millisecond):
		}
	}
	dhid, _ := wfs.AcquireDirectoryHandle()
	listed := &listedPlus{}
	if st := listed.read(wfs, runInode, dhid, true); st != fuse.OK || !slices.Equal(listed.names, []string{"model.bin"}) {
		t.Errorf("listed %v, %v", listed.names, st)
	}
	if st := <-renamed; st != fuse.OK {
		t.Errorf("Rename = %v, want OK", st)
	}
	checkDirectoryAt(t, wfs, runInode, "/checkpoints/run.done")
}

// A program can be interrupted while its listing waits for a rename of the
// directory, and leaves no lock behind.
func TestInterruptedListingOfADirectoryBeingRenamed(t *testing.T) {
	wfs, fake, dirInode, runInode, _ := newRenameCommitWFS(t)
	dhid, _ := wfs.AcquireDirectoryHandle()
	fake.moved = func() {
		fake.moved = nil
		ctx, interrupt := context.WithCancel(context.Background())
		answered := make(chan fuse.Status, 1)
		go func() {
			answered <- wfs.doReadDirectory(ctx, &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: runInode}, Fh: uint64(dhid), Size: 1 << 20}, &listedPlus{}, true)
		}()
		time.Sleep(10 * time.Millisecond)
		interrupt()
		select {
		case st := <-answered:
			if st != fuse.EINTR {
				t.Errorf("interrupted listing = %v, want EINTR", st)
			}
		case <-time.After(5 * time.Second):
			t.Error("the interrupted listing still waits for the rename")
		}
	}
	for _, names := range [][2]string{{"run", "run.done"}, {"run.done", "run.old"}} {
		renamed := make(chan fuse.Status, 1)
		go func() { renamed <- renameFile(wfs, dirInode, dirInode, names[0], names[1]) }()
		select {
		case st := <-renamed:
			if st != fuse.OK {
				t.Fatalf("Rename %s = %v, want OK", names[0], st)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("the rename of %s does not end", names[0])
		}
		// The lock that the interrupted request was waiting for is granted now.
		time.Sleep(20 * time.Millisecond)
	}
	listed := &listedPlus{}
	if st := listed.read(wfs, runInode, dhid, true); st != fuse.OK || !slices.Equal(listed.names, []string{"model.bin"}) {
		t.Errorf("listed %v, %v", listed.names, st)
	}
}

// A listing goes on when the directory is renamed between two of its replies.
// The files it lists from then on are at the new path, also those it had read
// before: under the old one, they would be those of a later directory there.
func TestListingGoesOnInARenamedDirectory(t *testing.T) {
	const to = util.FullPath("/checkpoints/run.done")
	wfs, fake, dirInode, runInode, _ := newRenameCommitWFS(t)
	want := []string{"model.bin"}
	for i := range 20 {
		name := fmt.Sprintf("part-%02d", i)
		addRenameRaceFile(wfs, fake, util.FullPath("/checkpoints/run").Child(name), &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileMode: 0o644}})
		want = append(want, name)
	}
	dhid, _ := wfs.AcquireDirectoryHandle()
	listed := &listedPlus{}
	if st := listed.read(wfs, runInode, dhid, false); st != fuse.OK || len(listed.names) == 0 || len(listed.names) == len(want) {
		t.Fatalf("first reply: %v, %v", listed.names, st)
	}
	if st := renameFile(wfs, dirInode, dirInode, "run", "run.done"); st != fuse.OK {
		t.Fatalf("Rename = %v, want OK", st)
	}
	if st := listed.read(wfs, runInode, dhid, true); st != fuse.OK || !slices.Equal(listed.names, want) {
		t.Errorf("listed %v, %v, want %v", listed.names, st, want)
	}
	for i, name := range listed.names {
		if path, _ := wfs.inodeToPath.GetPath(listed.nodes[i].NodeId); path != to.Child(name) {
			t.Errorf("%s is inode %d, which the mount has at %q", name, listed.nodes[i].NodeId, path)
		}
		if wfs.inodeToPath.HasPath(util.FullPath("/checkpoints/run").Child(name)) {
			t.Errorf("the mount still has a node at the old path of %s", name)
		}
	}
}
