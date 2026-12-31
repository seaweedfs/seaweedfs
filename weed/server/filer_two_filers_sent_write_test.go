package weed_server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// An overwrite is on its way from B to the write owner when B gets a change of
// the same file. The change waits, and is made to the file as overwritten.
func TestChangeOfAFileWhoseOverwriteIsSentOn(t *testing.T) {
	const oldChunk, newChunk = "5,6100000001", "5,6200000001"
	inDir := func(r *linkedRound, x string) (string, string) { return r.dir, x }
	tagging := func(method, query string) func(ctx context.Context, r *linkedRound, x string) error {
		return func(ctx context.Context, r *linkedRound, x string) error {
			req := httptest.NewRequest(method, r.dir+"/"+x+query, nil).WithContext(ctx)
			req.Header.Set("Seaweed-New", "tag")
			if method == http.MethodDelete {
				r.h.fsB.DeleteTaggingHandler(httptest.NewRecorder(), req)
			} else {
				r.h.fsB.PutTaggingHandler(httptest.NewRecorder(), req)
			}
			return nil
		}
	}
	for _, change := range []struct {
		name string
		make func(ctx context.Context, r *linkedRound, x string) error
		at   func(r *linkedRound, x string) (dir, name string)
	}{
		{"rename", func(ctx context.Context, r *linkedRound, x string) error {
			_, err := r.h.fsB.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: r.dir, OldName: x, NewDirectory: r.dir, NewName: "moved"})
			return err
		}, func(r *linkedRound, x string) (string, string) { return r.dir, "moved" }},
		{"rename of the folder", func(ctx context.Context, r *linkedRound, x string) error {
			dir, name := util.FullPath(r.dir).DirAndName()
			_, err := r.h.fsB.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: dir, OldName: name, NewDirectory: dir, NewName: name + "moved"})
			return err
		}, func(r *linkedRound, x string) (string, string) { return r.dir + "moved", x }},
		{"put tags", tagging(http.MethodPut, "?tagging"), inDir},
		{"delete tags", tagging(http.MethodDelete, "?tagging=Old"), inDir},
		{"evict", func(ctx context.Context, r *linkedRound, x string) error {
			_, err := r.h.fsB.uncacheRemoteEntry(ctx, util.NewFullPath(r.dir, x), 0, nil)
			return err
		}, inDir},
	} {
		for _, overwrite := range plainWrites {
			t.Run(change.name+"/"+overwrite.name, func(t *testing.T) {
				h := newLinkingFilers(t, newMapStore(t))
				r := h.newRound()
				x := r.nameOwnedBy("f", h.addrA)
				stored := overwriting(r.dir, x, raceChunk(oldChunk))
				stored.Extended = map[string][]byte{"Seaweed-Old": []byte("tag")}
				stored.Remote = &filer_pb.RemoteEntry{StorageName: "s", RemoteSize: 4, LastLocalSyncTsNs: stored.Mtime.UnixNano()}
				if err := h.fsA.filer.CreateEntry(context.Background(), stored, nil, false, false, nil, false, 255); err != nil {
					t.Fatal(err)
				}
				old, err := r.lookup(h.addrA, x)
				if err != nil {
					t.Fatal(err)
				}
				written := proto.Clone(old).(*filer_pb.Entry)
				written.RemoteEntry = nil

				dir, name := change.at(r, x)
				pause := newPausePoint(util.NewFullPath(dir, name), nil)
				resume := sync.OnceFunc(func() { close(pause.resume) })
				defer time.AfterFunc(2*time.Second, resume).Stop() // the overwrite may try again
				changed := make(chan error, 1)
				sent := false
				onSent := func() {
					if sent {
						return
					}
					sent = true
					go func() {
						changed <- change.make(context.WithValue(context.Background(), pauseKey{}, pause), r, x)
					}()
					select {
					case <-pause.reached: // it did not wait
					case <-time.After(50 * time.Millisecond):
					}
				}
				h.callsA.onForwardedWrite(onSent)
				err = overwrite.write(context.Background(), h.fsB, r.dir, x, written, raceChunk(newChunk))
				resume()
				if err != nil || !sent {
					t.Fatalf("overwrite: %v, sent on: %v", err, sent)
				}
				if err := <-changed; err != nil {
					t.Fatal(err)
				}
				entry, err := h.fsA.filer.FindEntry(context.Background(), util.NewFullPath(dir, name))
				if err != nil {
					t.Fatal(err)
				}
				if !readsChunk(entry, newChunk) {
					t.Errorf("the file has %v, not what was written", entry.Chunks)
				}
				if deleted := append(queuedDeletions(h.fsA.filer), queuedDeletions(h.fsB.filer)...); slices.Contains(deleted, newChunk) {
					t.Errorf("deleted %v", deleted)
				}
			})
		}
	}
}

// Two filers may wait for each other while their rings disagree, but not for good.
func TestSentWriteWaitEnds(t *testing.T) {
	limit := sentWriteWait
	sentWriteWait = 20 * time.Millisecond
	t.Cleanup(func() { sentWriteWait = limit })
	fs := newLinkingFilers(t, newMapStore(t)).fsA

	answered := fs.noteSentWrite("/d/x")
	for _, tc := range []struct {
		path  util.FullPath
		waits bool
	}{{"/d/x", true}, {"/d", true}, {"/d/xy", false}, {"/d/x/y", false}} {
		start := time.Now()
		unlock, _ := fs.lockEntryWrite("test", tc.path)
		if waited := time.Since(start) >= sentWriteWait; tc.waits && !waited {
			t.Errorf("%s did not wait", tc.path)
		}
		unlock()
	}
	answered()
	if len(fs.sentWrites.paths) > 0 {
		t.Errorf("left: %v", fs.sentWrites.paths)
	}
}
