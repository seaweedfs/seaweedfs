package weed_server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// No rollback takes back what a rename writes outside the store's transaction.
// Once it has written something, it goes on to its end when its client goes
// away, and all clients, this one if it is still there, hear of everything it
// moved.
func TestStreamRenameEndsWithoutItsClient(t *testing.T) {
	const files, mount = 4, 77
	for _, pathSpecific := range []bool{false, true} {
		for after := 0; after <= 2*(files+1); after++ {
			t.Run(fmt.Sprintf("path-specific store %v/client gone after %d writes", pathSpecific, after), func(t *testing.T) {
				withTransactions := newTxnRenameStore()
				withTransactions.entries["/ckpt/archive"] = newDirectoryEntry("/ckpt/archive", 101)
				var f *filer.Filer
				var store *renameTestStore // that has the directory below root
				var root string
				if pathSpecific {
					store = newRenameTestStore()
					f = newRenameTestFiler(t, withTransactions)
					f.Store.(*filer.FilerStoreWrapper).AddPathSpecificStore("/ckpt/archive/", "archive", store)
				} else {
					store, root = withTransactions.renameTestStore, "/ckpt/archive"
					f = newRenameTestFiler(t, store)
				}
				store.entries[root+"/tmp"] = newDirectoryEntry(root+"/tmp", 102)
				for i := range files {
					p := fmt.Sprintf("%s/tmp/w%d", root, i)
					store.entries[p] = fileEntryWithChunk(p, uint64(103+i), fmt.Sprintf("%d,0a01", i+1))
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				if after == 0 {
					cancel()
				}
				writes := 0
				store.afterOp = func(string, util.FullPath) {
					if writes++; writes == after {
						cancel()
					}
				}
				queue := &captureQueue{}
				swapNotificationQueue(t, queue)
				server := &FilerServer{filer: f, entryLockTable: util.NewLockTable[util.FullPath]()}

				err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
					OldDirectory: "/ckpt/archive", OldName: "tmp", NewDirectory: "/ckpt/archive", NewName: "step-1",
					Signatures: []int32{mount},
				}, &canceledRenameStream{ctx: ctx})
				if err == nil {
					t.Error("StreamRenameEntry = nil, want why the client was not answered")
				}

				var stayed, moved int
				for i := range files {
					if _, err := f.FindEntry(context.Background(), util.FullPath(fmt.Sprintf("/ckpt/archive/tmp/w%d", i))); err == nil {
						stayed++
					}
					if _, err := f.FindEntry(context.Background(), util.FullPath(fmt.Sprintf("/ckpt/archive/step-1/w%d", i))); err == nil {
						moved++
					}
				}
				events := len(queue.snapshot())
				for _, event := range queue.snapshot() {
					if slices.Contains(event.notification.Signatures, mount) {
						t.Errorf("the client is not sent the event of %s, whose response it missed", event.key)
					}
				}
				if after == 0 && (stayed != files || moved != 0 || writes != 0 || events != 0) {
					t.Errorf("%d files stayed and %d moved with %d writes and %d events, want nothing done", stayed, moved, writes, events)
				}
				if after != 0 && (stayed != 0 || moved != files || writes != 2*(files+1) || events != files+1) {
					t.Errorf("%d files stayed and %d moved with %d writes and %d events, want %d moved with %d and %d",
						stayed, moved, writes, events, files, 2*(files+1), files+1)
				}
			})
		}
	}
}

// brokenRenameStream fails its responses from the one numbered broken on, while
// its context is not canceled yet.
type brokenRenameStream struct {
	canceledRenameStream
	broken, sent int
}

var errRenameStreamBroken = errors.New("the stream is broken")

func (s *brokenRenameStream) Send(*filer_pb.StreamRenameEntryResponse) error {
	if s.sent++; s.sent >= s.broken {
		return errRenameStreamBroken
	}
	return nil
}

func TestStreamRenameEndsWithoutItsStream(t *testing.T) {
	const mount = 77
	for broken := 1; broken <= 4; broken++ {
		t.Run(fmt.Sprintf("from response %d", broken), func(t *testing.T) {
			store := newRenameTestStore()
			store.entries["/ckpt"] = newDirectoryEntry("/ckpt", 100)
			store.entries["/ckpt/tmp"] = newDirectoryEntry("/ckpt/tmp", 101)
			store.entries["/ckpt/tmp/w"] = fileEntryWithChunk("/ckpt/tmp/w", 102, "1,0a01")
			queue := &captureQueue{}
			swapNotificationQueue(t, queue)
			f := newRenameTestFiler(t, store)
			server := &FilerServer{filer: f, entryLockTable: util.NewLockTable[util.FullPath]()}

			stream := &brokenRenameStream{canceledRenameStream: canceledRenameStream{ctx: context.Background()}, broken: broken}
			err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
				OldDirectory: "/ckpt", OldName: "tmp", NewDirectory: "/ckpt", NewName: "step-1",
				Signatures: []int32{mount},
			}, stream)
			if !errors.Is(err, errRenameStreamBroken) {
				t.Errorf("StreamRenameEntry = %v, want why the client was not answered", err)
			}
			if stream.sent != broken {
				t.Errorf("%d responses were tried, want none after the one that failed, %d", stream.sent, broken)
			}
			if _, err := f.FindEntry(context.Background(), "/ckpt/step-1/w"); err != nil {
				t.Errorf("the file under its new name: %v", err)
			}
			if _, err := f.FindEntry(context.Background(), "/ckpt/tmp/w"); !errors.Is(err, filer_pb.ErrNotFound) {
				t.Errorf("the file under its old name: %v, want not found", err)
			}
			events := queue.snapshot()
			if len(events) != 2 {
				t.Errorf("%d events, want 2", len(events))
			}
			for _, event := range events {
				if slices.Contains(event.notification.Signatures, mount) {
					t.Errorf("the client is not sent the event of %s, whose response it missed", event.key)
				}
			}
		})
	}
}
