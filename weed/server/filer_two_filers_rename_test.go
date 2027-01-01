package weed_server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// heldStore is one filer's view of the shared store, which holds that filer at
// one of its writes.
type heldStore struct {
	*racingStore
	writes          atomic.Int64 // up to that one, with it
	reached, resume chan struct{}
}

func (s *heldStore) write() {
	if s.writes.Add(-1) == 0 {
		close(s.reached)
		<-s.resume
	}
}

func (s *heldStore) InsertEntry(ctx context.Context, entry *filer.Entry) error {
	s.write()
	return s.racingStore.InsertEntry(ctx, entry)
}

func (s *heldStore) UpdateEntry(ctx context.Context, entry *filer.Entry) error {
	s.write()
	return s.racingStore.UpdateEntry(ctx, entry)
}

func (s *heldStore) DeleteEntry(ctx context.Context, p util.FullPath) error {
	s.write()
	return s.racingStore.DeleteEntry(ctx, p)
}

// putDirectory stores the directory /ckpt/<name> with files name0, name1, ...
func (s *renameTestStore) putDirectory(name string, files int) {
	inode := uint64(100 * (len(s.entries) + 1))
	s.entries["/ckpt"] = newDirectoryEntry("/ckpt", 99)
	s.entries["/ckpt/"+name] = newDirectoryEntry("/ckpt/"+name, inode)
	for i := range files {
		p := fmt.Sprintf("/ckpt/%s/%s%d", name, name, i)
		s.entries[p] = fileEntryWithChunk(p, inode+uint64(i)+1, fmt.Sprintf("%d,0a01", inode+uint64(i)))
	}
}

// where counts the files of putDirectory by where they are.
func (s *renameTestStore) where() map[string]int {
	at := map[string]int{}
	for p, entry := range s.entries {
		if !entry.IsDirectory() {
			dir, name := util.FullPath(p).DirAndName()
			at[strings.TrimPrefix(dir, "/ckpt/")+" has "+strings.TrimRight(name, "0123456789")]++
		}
	}
	return at
}

// renameOn renames /ckpt/<from> to /ckpt/<to> through the filer at addr.
func (c *twoFilers) renameOn(addr pb.ServerAddress, from, to string) error {
	return pb.WithFilerClient(true, 0, addr, c.dial, func(client filer_pb.SeaweedFilerClient) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		stream, err := client.StreamRenameEntry(ctx, &filer_pb.StreamRenameEntryRequest{
			OldDirectory: "/ckpt", OldName: from, NewDirectory: "/ckpt", NewName: to,
		})
		for err == nil {
			_, err = stream.Recv()
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	})
}

// A filer is on its way through the rename of a directory when another gets one
// of the same directory, or of another one to the same name. A client whose
// connection breaks sends its rename again like this.
func TestTwoFilersDoNotRenameADirectoryAtOnce(t *testing.T) {
	const files = 2
	for _, second := range []struct{ name, from, to, want string }{
		{"the same rename", "old", "new", "not found"},
		{"to another name", "old", "other", "not found"},
		{"another directory to the name", "second", "new", "not empty"},
	} {
		for write := 1; write <= 2*(files+1); write++ {
			t.Run(fmt.Sprintf("%s/at write %d", second.name, write), func(t *testing.T) {
				shared := newRenameTestStore()
				shared.putDirectory("old", files)
				shared.putDirectory("second", files)
				h := newLinkingFilers(t, shared)
				store := &heldStore{racingStore: &racingStore{shared}, reached: make(chan struct{}), resume: make(chan struct{})}
				store.writes.Store(int64(write))
				h.fsA.filer.Store = filer.NewFilerStoreWrapper(store)

				first := make(chan error, 1)
				go func() { first <- h.renameOn(h.addrA, "old", "new") }()
				select {
				case <-store.reached:
				case err := <-first:
					t.Fatalf("the first rename ended before write %d: %v", write, err)
				}
				var err error
				ended := make(chan struct{})
				go func() {
					defer close(ended)
					err = h.renameOn(h.addrB, second.from, second.to)
				}()
				select {
				case <-ended:
					t.Errorf("the second rename did not wait for the first: %v", err)
				case <-time.After(100 * time.Millisecond):
				}
				close(store.resume)
				if err := <-first; err != nil {
					t.Errorf("the first rename: %v", err)
				}
				if <-ended; err == nil || !strings.Contains(err.Error(), second.want) {
					t.Errorf("the second rename: %v, want %s", err, second.want)
				}
				if at := shared.where(); len(at) != 2 || at["new has old"] != files || at["second has second"] != files {
					t.Errorf("files: %v (the second rename: %v)", at, err)
				}
			})
		}
	}
}

// A filer of the lock ring that does not answer holds a rename up for a moment.
// The directory is empty: files in it need locks of their own.
func TestDirectoryRenameGoesOnWithoutALock(t *testing.T) {
	defer func(wait time.Duration) { directoryLockWait = wait }(directoryLockWait)
	directoryLockWait = 200 * time.Millisecond
	shared := newRenameTestStore()
	h := newLinkingFilers(t, shared)
	const gone = pb.ServerAddress("127.0.0.1:1.1")
	setRing(h.fsA, 0, []pb.ServerAddress{h.addrA, h.addrB, gone})
	name := "d"
	for primary := h.addrA; primary != gone; primary, _ = h.fsA.filer.Dlm.LockRing.GetPrimaryAndBackup("rename./ckpt/" + name) {
		name += "d"
	}
	shared.putDirectory(name, 0)
	if err := h.renameOn(h.addrA, name, "new"); err != nil {
		t.Fatal(err)
	}
	if shared.entries["/ckpt/new"] == nil || shared.entries["/ckpt/"+name] != nil {
		t.Error("the directory is not renamed")
	}
}

// A store that refuses the later one of two commits needs no lock, unless a part
// of the directory, or of what comes to be below its new name, is not in it.
func TestDirectoryRenameLocksForAnotherStoreBelow(t *testing.T) {
	for _, tc := range []struct {
		name, other string // kept in a path-specific store
		waits       bool
	}{
		{"none", "", false},
		{"another directory", "/ckpt/second/", false},
		{"below the old name", "/ckpt/old/logs/", true},
		{"below the new name", "/ckpt/new/logs/", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shared := newTxnRenameStore()
			shared.putDirectory("old", 1)
			h := newLinkingFilers(t, conflictRefusingStore{shared})
			if tc.other != "" {
				for _, fs := range []*FilerServer{h.fsA, h.fsB} {
					fs.filer.Store.(*filer.FilerStoreWrapper).AddPathSpecificStore(tc.other, "other", newRenameTestStore())
				}
			}
			_, unlock, err := h.fsA.lockRename(context.Background(), "test", "/ckpt/old", "/ckpt/new")
			if err != nil {
				t.Fatal(err)
			}
			defer unlock()
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			_, unlockSecond, err := h.fsB.lockRename(ctx, "test", "/ckpt/old", "/ckpt/new")
			if err == nil {
				unlockSecond()
			}
			if waits := status.Code(err) == codes.DeadlineExceeded; waits != tc.waits || !waits && err != nil {
				t.Errorf("the other filer's rename waits: %v (%v), want %v", waits, err, tc.waits)
			}
		})
	}
}

// A name with nothing at it may be where another filer is moving a directory.
func TestRenameOfAMissingNameWaitsForADirectoryMovedThere(t *testing.T) {
	shared := newRenameTestStore()
	shared.putDirectory("moved", 1)
	h := newLinkingFilers(t, shared)
	_, unlock, err := h.fsA.lockRename(context.Background(), "test", "/ckpt/moved", "/ckpt/old")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, unlockSecond, err := h.fsB.lockRename(ctx, "test", "/ckpt/old", "/ckpt/new")
	if err == nil {
		unlockSecond()
	}
	if status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("the other filer's rename did not wait: %v", err)
	}
}

// While the store does not say what is at a name of a rename, nobody knows
// whether it needs the lock.
func TestRenameIsRefusedWhenItsNamesCannotBeLookedUp(t *testing.T) {
	shared := newRenameTestStore()
	shared.putDirectory("old", 1)
	h := newLinkingFilers(t, shared)
	shared.findErr = errors.New("no answer from the store")
	if _, _, err := h.fsA.lockRename(context.Background(), "test", "/ckpt/old", "/ckpt/new"); !errors.Is(err, shared.findErr) {
		t.Errorf("the rename goes on without the lock: %v", err)
	}
}
