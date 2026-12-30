package weed_server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// linkFrom is link(2) as a mount sends it. The write owner of src makes the link.
func (r *linkedRound) linkFrom(addr pb.ServerAddress, dir, src, dst string) error {
	return r.call(addr, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, err := client.LinkEntry(ctx, &filer_pb.LinkEntryRequest{OldDirectory: dir, OldName: src, NewDirectory: r.dir, NewName: dst})
		if err == nil && resp.GetCreated().GetError() != "" {
			err = errors.New(resp.GetCreated().GetError())
		}
		return err
	})
}

// checkNamesKeepData deletes the names that are left of paths one by one, and
// fails when the chunk of a file goes while a name still has it. The file at
// the first path has its chunk.
func (r *linkedRound) checkNamesKeepData(paths ...util.FullPath) {
	r.h.t.Helper()
	ctx := context.Background()
	if entry, err := r.h.shared.FindEntry(ctx, paths[0]); err != nil || len(entry.GetChunks()) != 1 {
		r.h.t.Fatalf("%s has no chunk: %v, %v", paths[0], entry, err)
	}
	var deleted []string
	queued := func() {
		for _, fs := range []*FilerServer{r.h.fsA, r.h.fsB} {
			deleted = append(deleted, queuedDeletions(fs.filer)...)
		}
	}
	queued()
	for i, p := range paths {
		for _, left := range paths[i:] {
			entry, err := r.h.shared.FindEntry(ctx, left)
			if err != nil {
				continue
			}
			for _, chunk := range entry.GetChunks() {
				if slices.Contains(deleted, chunk.GetFileIdString()) {
					r.h.t.Fatalf("%s is left and its chunk %s was deleted, before %s was", left, chunk.GetFileIdString(), p)
				}
			}
		}
		dir, name := p.DirAndName()
		if err := r.call(r.h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
			_, err := client.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: dir, Name: name, IsDeleteData: true})
			return err
		}); err != nil && status.Code(err) != codes.NotFound {
			r.h.t.Fatalf("delete %s: %v", p, err)
		}
		queued()
	}
}

// newFile stores a file with a chunk of its own, and no hard link.
func (r *linkedRound) newFile(dir, name string, key uint64) {
	r.h.t.Helper()
	fileId := fmt.Sprintf("5,%x00000001", key)
	if err := r.call(r.h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		return filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{
			Directory: dir, Entry: &filer_pb.Entry{Name: name, Attributes: raceFileAttributes(), Chunks: raceChunk(fileId)},
		})
	}); err != nil {
		r.h.t.Fatalf("create %s/%s: %v", dir, name, err)
	}
}

// A rename through one filer has read a file, and another filer gives the file
// its first hard link before the rename has stored it at its new name.
func TestFirstLinkOfAFileThatAnotherFilerRenames(t *testing.T) {
	for _, tc := range []struct {
		name      string
		inFolder  bool // the folder of the file is renamed
		overIt    bool // the file is the target of the rename
		noReplace bool
	}{
		{name: "file"},
		{name: "file, no replace", noReplace: true},
		{name: "folder", inFolder: true},
		{name: "over the file", overIt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLinkingFilers(t, newMapStore(t))
			r := h.newRound()
			dir, z := r.dir, r.nameOwnedBy("z", h.addrB)
			f := r.nameOwnedBy("f", h.addrA)
			from, to := util.NewFullPath(dir, f), util.NewFullPath(dir, z)
			linkDir, written := dir, to
			if tc.inFolder {
				linkDir = dir + "/d"
				f = (&linkedRound{h: h, dir: linkDir}).nameOwnedBy("f", h.addrA)
				from, to = util.FullPath(linkDir), util.NewFullPath(dir, "e")
				written = to.Child(f)
			}
			r.newFile(linkDir, f, 0x11)
			paths := []util.FullPath{written, util.NewFullPath(dir, "w"), util.NewFullPath(linkDir, f)}
			if tc.overIt {
				r.newFile(dir, "source", 0x12)
				from, to = util.NewFullPath(dir, "source"), from
				written = to
				paths = []util.FullPath{to, util.NewFullPath(dir, "w"), from}
			}

			pause := newPausePoint(written, nil)
			renamed, linked := make(chan error, 1), make(chan error, 1)
			go func() {
				oldDir, oldName := from.DirAndName()
				newDir, newName := to.DirAndName()
				_, err := h.fsB.AtomicRenameEntry(context.WithValue(context.Background(), pauseKey{}, pause), &filer_pb.AtomicRenameEntryRequest{
					OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName, FailIfTargetExists: tc.noReplace,
				})
				renamed <- err
			}()
			select {
			case <-pause.reached:
			case err := <-renamed:
				t.Fatalf("the rename ended without a write of %s: %v", written, err)
			}
			go func() { linked <- r.linkFrom(h.addrA, linkDir, f, "w") }()
			select {
			case err := <-linked:
				linked <- err
			case <-time.After(300 * time.Millisecond): // waits for the rename
			}
			close(pause.resume)
			if err := <-renamed; err != nil {
				t.Fatal(err)
			}
			err := <-linked
			if tc.overIt && err != nil {
				t.Fatal(err) // the file that has the name now is linked
			}
			if !tc.overIt && status.Code(err) != codes.NotFound {
				t.Errorf("link of a file that was renamed: %v", err)
			}
			r.checkNamesKeepData(paths...)
		})
	}
}

// With nothing held: whichever comes first, no name loses its data and the file
// counts the names it has.
func TestFirstLinksAndRenamesAtOnceThroughTwoFilers(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	for round := range 60 {
		r := h.newRound()
		linkDir, from, to := r.dir, "f", "z"
		if round%2 == 1 {
			linkDir, from, to = r.dir+"/d", "d", "e"
		}
		r.newFile(linkDir, "f", uint64(0x100+round))
		var wg sync.WaitGroup
		var renameErr, linkErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			renameErr = h.fsB.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
				OldDirectory: r.dir, OldName: from, NewDirectory: r.dir, NewName: to,
			}, discardRenameStream{})
		}()
		go func() { defer wg.Done(); linkErr = r.linkFrom(h.addrA, linkDir, "f", "w") }()
		wg.Wait()
		if renameErr != nil || linkErr != nil && status.Code(linkErr) != codes.NotFound {
			t.Fatalf("rename: %v, link: %v", renameErr, linkErr)
		}
		moved := util.NewFullPath(r.dir, to)
		if linkDir != r.dir {
			moved = moved.Child("f")
		}
		paths := []util.FullPath{moved, util.NewFullPath(r.dir, "w"), util.NewFullPath(linkDir, "f")}
		var names int32
		var linkId filer.HardLinkId
		for _, p := range paths {
			if entry, err := h.shared.FindEntry(context.Background(), p); err == nil {
				names++
				if len(entry.HardLinkId) > 0 {
					linkId = entry.HardLinkId
				}
			}
		}
		if linkErr == nil && (names != 2 || len(linkId) == 0) || linkErr != nil && names != 1 {
			t.Errorf("round %d: %d names, link error %v", round, names, linkErr)
		}
		if r.linkId = linkId; len(linkId) > 0 {
			if count := r.recordedCount(); count != names {
				t.Errorf("round %d: the file has %d names, its record counts %d", round, names, count)
			}
		}
		r.checkNamesKeepData(paths...)
	}
}

// failingRead has the store fail the read of path after the first `after` ones.
type failingRead struct {
	path  util.FullPath
	after int
}

type failingReadKey struct{}

var errReadFailed = errors.New("the store did not answer")

func (s *gatedStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	if failing, ok := ctx.Value(failingReadKey{}).(*failingRead); ok && failing.path == p {
		if failing.after--; failing.after < 0 {
			return nil, errReadFailed
		}
	}
	return s.racingStore.FindEntry(ctx, p)
}

// A file that cannot be read is not taken for none, which needs no lock.
func TestLockLinksAtAFileThatCannotBeRead(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	r.newFile(r.dir, "f", 0x11)
	f, z := util.NewFullPath(r.dir, "f"), util.NewFullPath(r.dir, "z")
	for reads := range 2 {
		ctx := context.WithValue(context.Background(), failingReadKey{}, &failingRead{path: f, after: reads})
		if _, _, err := h.fsB.lockLinksAt(ctx, "test", nil, f, z); !errors.Is(err, errReadFailed) {
			t.Errorf("read %d failed: %v", reads+1, err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, unlock, err := h.fsB.lockLinksAt(ctx, "test", nil, f, z)
	if err != nil {
		t.Fatalf("the locks were kept: %v", err)
	}
	unlock()
}
