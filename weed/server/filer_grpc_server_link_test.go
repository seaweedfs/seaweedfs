package weed_server

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// newFile is a file with the one name x and no link id.
func (h *linkingFilers) newFile(inode uint64) *linkedRound {
	h.t.Helper()
	h.rounds++
	r := &linkedRound{h: h, dir: fmt.Sprintf("/links/%d", h.rounds), fileId: needle.NewFileId(3, uint64(h.rounds), 1).String()}
	attributes := raceFileAttributes()
	attributes.Inode = inode
	if err := r.create(h.addrA, &filer_pb.Entry{Name: "x", Attributes: attributes, Chunks: raceChunk(r.fileId)}, false); err != nil {
		h.t.Fatal(err)
	}
	return r
}

func (r *linkedRound) linkEntry(addr pb.ServerAddress, inode uint64, from, to string) (resp *filer_pb.LinkEntryResponse, err error) {
	err = r.call(addr, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, err = client.LinkEntry(ctx, &filer_pb.LinkEntryRequest{OldDirectory: r.dir, OldName: from, Inode: inode, NewDirectory: r.dir, NewName: to})
		return err
	})
	return resp, err
}

func TestLinkEntry(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newFile(77)
	for i, name := range []string{r.nameOwnedBy("a", h.addrA), r.nameOwnedBy("b", h.addrB)} {
		resp, err := r.linkEntry(h.addrA, 77, "x", name)
		if err != nil || resp.Created.ErrorCode != filer_pb.FilerError_OK {
			t.Fatalf("link %s: %v %v", name, resp, err)
		}
		source, created := resp.Source.GetMetadataEvent().GetEventNotification().GetNewEntry(), resp.Created.GetMetadataEvent().GetEventNotification().GetNewEntry()
		if source.GetName() != "x" || created.GetName() != name || created.GetHardLinkCounter() != int32(i+2) {
			t.Errorf("the answer has %v and %v", source, created)
		}
		for _, each := range []string{"x", name} {
			entry, err := r.lookup(h.addrB, each)
			if err != nil || entry.HardLinkCounter != int32(i+2) || entry.Attributes.Inode != 77 || !sameLinkId(entry, created) {
				t.Errorf("%s after %d links: %v %v", each, i+1, entry, err)
			}
			if entry.Attributes.Mtime != raceFileAttributes().Mtime || entry.Attributes.Ctime <= entry.Attributes.Mtime {
				t.Errorf("%s: mtime %d, ctime %d", each, entry.Attributes.Mtime, entry.Attributes.Ctime)
			}
		}
		r.linkId = created.HardLinkId
	}
	if r.unlinkAllBut("x", r.nameOwnedBy("a", h.addrA), r.nameOwnedBy("b", h.addrB)) {
		t.Error("the data went before the last name")
	}
}

func sameLinkId(a, b *filer_pb.Entry) bool {
	return len(a.GetHardLinkId()) > 0 && string(a.GetHardLinkId()) == string(b.GetHardLinkId())
}

func TestLinkEntryRefusals(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newFile(77)
	if err := r.create(h.addrA, &filer_pb.Entry{Name: "taken", Attributes: raceFileAttributes()}, false); err != nil {
		t.Fatal(err)
	}
	directory := raceFileAttributes()
	directory.FileMode = uint32(os.ModeDir | 0o755)
	if err := r.create(h.addrA, &filer_pb.Entry{Name: "dir", IsDirectory: true, Attributes: directory}, false); err != nil {
		t.Fatal(err)
	}
	for _, refused := range []struct {
		from  string
		inode uint64
		want  codes.Code
	}{{"x", 78, codes.FailedPrecondition}, {"dir", 0, codes.FailedPrecondition}, {"none", 0, codes.NotFound}} {
		if _, err := r.linkEntry(h.addrA, refused.inode, refused.from, "new"); status.Code(err) != refused.want {
			t.Errorf("link %s as %d: %v, want %v", refused.from, refused.inode, err, refused.want)
		}
	}
	if resp, err := r.linkEntry(h.addrA, 77, "x", "taken"); err != nil || resp.Created.ErrorCode != filer_pb.FilerError_ENTRY_ALREADY_EXISTS {
		t.Errorf("link over a name: %v %v", resp, err)
	}
	if x, err := r.lookup(h.addrA, "x"); err != nil || len(x.HardLinkId) != 0 {
		t.Errorf("the refused links left %v %v", x, err)
	}
	if _, err := r.lookup(h.addrA, "new"); err == nil {
		t.Error("a refused link made its name")
	}
}

// Mounts show a hash for a file stored without a number, and keep showing it.
func TestLinkEntryOfAFileWithoutANumber(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newFile(1)
	path := util.NewFullPath(r.dir, "x")
	stored, err := h.shared.FindEntry(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	stored.Inode = 0
	if err := h.shared.UpdateEntry(context.Background(), stored); err != nil {
		t.Fatal(err)
	}
	shown := path.AsInode(stored.Crtime.Unix())
	if _, err := r.linkEntry(h.addrA, shown+1, "x", "y"); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("link of another number: %v", err)
	}
	if _, err := r.linkEntry(h.addrA, shown, "x", "y"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"x", "y"} {
		if entry, err := r.lookup(h.addrA, name); err != nil || entry.Attributes.Inode != shown {
			t.Errorf("%s has %d, want %d: %v", name, entry.GetAttributes().GetInode(), shown, err)
		}
	}
}

// Links of a file that has one name, all at once and through both filers: one
// link id, and every name counted.
func TestLinkEntriesAtOnce(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	for range 20 {
		r := h.newFile(77)
		var wg sync.WaitGroup
		names := []string{"x"}
		for i := range 8 {
			name := fmt.Sprintf("n%d", i)
			names = append(names, name)
			wg.Add(1)
			go func() {
				defer wg.Done()
				resp, err := r.linkEntry([]pb.ServerAddress{h.addrA, h.addrB}[i%2], 77, "x", name)
				if err != nil || resp.Created.ErrorCode != filer_pb.FilerError_OK {
					t.Errorf("link %s: %v %v", name, resp, err)
				}
			}()
		}
		wg.Wait()
		for _, name := range names {
			if entry, err := r.lookup(h.addrA, name); err != nil || entry.HardLinkCounter != int32(len(names)) {
				t.Fatalf("%s: %v %v, want %d names", name, entry, err, len(names))
			}
		}
	}
}

// The file's only name goes while it gets another one. Either the new name is
// there and has the data, or the link fails.
func TestLinkEntryWhileTheOnlyNameGoes(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	made := 0
	for i := range 300 {
		r := h.newFile(77)
		linked := make(chan error, 1)
		go func() {
			_, err := r.linkEntry(h.addrB, 77, "x", "y")
			linked <- err
		}()
		for range i % 7 * 200 { // moves the unlink through the link
			_ = fmt.Sprint(i)
		}
		if err := r.unlink(h.addrA, "x"); err != nil {
			t.Fatal(err)
		}
		linkErr := <-linked
		entry, err := r.lookup(h.addrA, "y")
		if (linkErr == nil) != (err == nil) {
			t.Fatalf("link: %v, but the new name: %v", linkErr, err)
		}
		if err != nil {
			if code := status.Code(linkErr); code != codes.NotFound {
				t.Fatalf("link of a file that is gone: %v", linkErr)
			}
			continue
		}
		made++
		if entry.HardLinkCounter != 1 {
			t.Fatalf("one name is left and counted %d times", entry.HardLinkCounter)
		}
		if r.unlinkAllBut("y") {
			t.Fatalf("round %d: y is there and its data was deleted", i)
		}
	}
	t.Logf("%d of 300 links came first", made)
}

func TestCreateOfALinkWhoseFileIsGone(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	x, err := r.lookup(h.addrA, "x")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"x", "y"} {
		if err := r.unlink(h.addrA, name); err != nil {
			t.Fatal(err)
		}
	}
	x.Name = "z"
	err = r.call(h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: r.dir, Entry: x, OExcl: true, LinkMustExist: true})
		if err == nil && resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
			t.Errorf("answer: %v", resp)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.lookup(h.addrA, "z"); err == nil {
		t.Error("the refused name was stored")
	}
}
