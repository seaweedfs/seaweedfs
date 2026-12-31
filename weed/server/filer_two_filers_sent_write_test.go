package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// An overwrite is on its way from B to the write owner when B gets a change of
// the same file. The change waits, and is made to the file as overwritten.
func TestChangeOfAFileWhoseOverwriteIsSentOn(t *testing.T) {
	changeDuringOverwrite(t, false, false)
}

// The change waits as well if the client of the overwrite has gone.
func TestChangeOfAFileWhoseOverwriteIsGivenUp(t *testing.T) {
	changeDuringOverwrite(t, true, false)
}

// A change is not made if the write owner takes too long.
func TestChangeOfAFileWhoseOverwriteTakesLong(t *testing.T) {
	limit := sentWriteWait
	sentWriteWait = 20 * time.Millisecond
	t.Cleanup(func() { sentWriteWait = limit })
	changeDuringOverwrite(t, false, true)
}

func changeDuringOverwrite(t *testing.T, givenUp, refused bool) {
	const oldChunk, newChunk = "5,6100000001", "5,6200000001"
	inDir := func(r *linkedRound, x string) (string, string) { return r.dir, x }
	tagging := func(method, query string) func(ctx context.Context, r *linkedRound, x string) error {
		return func(ctx context.Context, r *linkedRound, x string) error {
			req := httptest.NewRequest(method, r.dir+"/"+x+query, nil).WithContext(ctx)
			req.Header.Set("Seaweed-New", "tag")
			answer := httptest.NewRecorder()
			if method == http.MethodDelete {
				r.h.fsB.DeleteTaggingHandler(answer, req)
				return answerError(answer, http.StatusAccepted, http.StatusOK) // OK: the overwrite left no such tag
			}
			r.h.fsB.PutTaggingHandler(answer, req)
			return answerError(answer, http.StatusAccepted)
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
		{"move over HTTP", func(ctx context.Context, r *linkedRound, x string) error {
			answer := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, r.dir+"/moved?mv.from="+r.dir+"/"+x, nil).WithContext(ctx)
			r.h.fsB.move(ctx, answer, req, &operation.StorageOption{})
			return answerError(answer, http.StatusNoContent)
		}, func(r *linkedRound, x string) (string, string) { return r.dir, "moved" }},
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
				ctx, giveUp := context.WithCancel(context.Background())
				defer giveUp()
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
					if givenUp {
						giveUp()
					}
					go func() {
						changed <- change.make(context.WithValue(context.Background(), pauseKey{}, pause), r, x)
					}()
					var waits <-chan time.Time
					if !refused {
						waits = time.After(50 * time.Millisecond)
					}
					select {
					case <-pause.reached: // it did not wait
					case err := <-changed:
						changed <- err
					case <-waits:
					}
				}
				h.callsA.onForwardedWrite(onSent)
				err = overwrite.write(ctx, h.fsB, r.dir, x, written, raceChunk(newChunk))
				resume()
				if err != nil || !sent {
					t.Fatalf("overwrite: %v, sent on: %v", err, sent)
				}
				if err := <-changed; refused != filer_pb.IsLockUnsettled(err) || err != nil && !refused {
					t.Errorf("change: %v", err)
				}
				if refused {
					dir, name = r.dir, x
				}
				entry, err := h.fsA.filer.FindEntry(context.Background(), util.NewFullPath(dir, name))
				if err != nil {
					t.Fatal(err)
				}
				if !readsChunk(entry, newChunk) {
					t.Errorf("the file has %v, not what was written", entry.Chunks)
				}
				if _, tagged := entry.Extended["Seaweed-New"]; tagged != (change.name == "put tags" && !refused) {
					t.Errorf("the file has the new tag: %v", tagged)
				}
				if _, tagged := entry.Extended["Seaweed-Old"]; tagged && change.name == "delete tags" && !refused {
					t.Error("the file still has the old tag")
				}
				if deleted := append(queuedDeletions(h.fsA.filer), queuedDeletions(h.fsB.filer)...); slices.Contains(deleted, newChunk) {
					t.Errorf("deleted %v", deleted)
				}
			})
		}
	}
}

// An overwrite of x is on its way from B to the write owner when B gets a write
// below x, which makes x a directory that keeps its chunks. The write waits.
func TestWriteBelowAFileWhoseOverwriteIsSentOn(t *testing.T) {
	const oldChunk, newChunk = "5,6500000001", "5,6600000001"
	child := func() *filer_pb.Entry { return &filer_pb.Entry{Name: "y", Attributes: raceFileAttributes()} }
	for _, below := range []struct {
		name  string
		write func(r *linkedRound, x string) error
	}{
		{"create", func(r *linkedRound, x string) error {
			return createThrough(context.Background(), r.h.fsB, r.dir+"/"+x, child())
		}},
		{"rename", func(r *linkedRound, x string) error {
			_, err := r.h.fsB.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{OldDirectory: r.dir, OldName: "src", NewDirectory: r.dir + "/" + x, NewName: "y"})
			return err
		}},
		{"object transaction", func(r *linkedRound, x string) error {
			resp, err := r.h.fsB.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
				LockKey:   r.dir + "/" + x + "/y",
				Mutations: []*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_PUT, Directory: r.dir + "/" + x, Name: "y", Entry: child()}},
			})
			if err == nil && resp.Error != "" {
				err = errors.New(resp.Error)
			}
			return err
		}},
	} {
		for _, overwrite := range plainWrites {
			t.Run(below.name+"/"+overwrite.name, func(t *testing.T) {
				h := newLinkingFilers(t, newMapStore(t))
				r := h.newRound()
				x := r.nameOwnedBy("f", h.addrA)
				if err := r.create(h.addrA, &filer_pb.Entry{Name: x, Attributes: raceFileAttributes(), Chunks: raceChunk(oldChunk)}, false); err != nil {
					t.Fatal(err)
				}
				if err := r.create(h.addrB, &filer_pb.Entry{Name: "src", Attributes: raceFileAttributes()}, false); err != nil {
					t.Fatal(err)
				}
				old, err := r.lookup(h.addrA, x)
				if err != nil {
					t.Fatal(err)
				}
				written := make(chan error, 1)
				sent := false
				h.callsA.onForwardedWrite(func() {
					if sent {
						return
					}
					sent = true
					go func() { written <- below.write(r, x) }()
					select {
					case err := <-written:
						t.Errorf("the write below the file did not wait: %v", err)
						written <- err
					case <-time.After(50 * time.Millisecond):
					}
				})
				if err := overwrite.write(context.Background(), h.fsB, r.dir, x, old, raceChunk(newChunk)); err != nil || !sent {
					t.Fatalf("overwrite: %v, sent on: %v", err, sent)
				}
				if err := <-written; err != nil {
					t.Fatalf("write below the file: %v", err)
				}
				entry, err := h.fsA.filer.FindEntry(context.Background(), util.NewFullPath(r.dir, x))
				if err != nil {
					t.Fatal(err)
				}
				if !entry.IsDirectory() || !readsChunk(entry, newChunk) {
					t.Errorf("a directory: %v, with %v, not what was written", entry.IsDirectory(), entry.Chunks)
				}
				if _, err := r.lookup(h.addrA, x+"/y"); err != nil {
					t.Errorf("the entry below the file: %v", err)
				}
			})
		}
	}
}

// answerError is the error of a handler that answers none of accepted: that of
// a refusal that asks for a retry if it is 503.
func answerError(answer *httptest.ResponseRecorder, accepted ...int) error {
	switch {
	case slices.Contains(accepted, answer.Code):
		return nil
	case answer.Code == http.StatusServiceUnavailable:
		return filer_pb.LockUnsettledError("%s", answer.Body)
	}
	return fmt.Errorf("answer %d: %s", answer.Code, answer.Body)
}

// The write owner refuses an overwrite sent on to it, as it waits for a write of
// its own. The client is to try again.
func TestSentOverwriteRefusedByTheOwner(t *testing.T) {
	limit := sentWriteWait
	sentWriteWait = 20 * time.Millisecond
	t.Cleanup(func() { sentWriteWait = limit })
	const oldChunk = "5,6300000001"
	for _, tc := range []struct {
		name  string
		write func(r *linkedRound, x string) error
	}{
		{"copy", func(r *linkedRound, x string) error {
			if err := r.create(r.h.addrA, &filer_pb.Entry{Name: "src", Attributes: raceFileAttributes(), Content: []byte("text")}, false); err != nil {
				return err
			}
			answer := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, r.dir+"/"+x+"?cp.from="+r.dir+"/src&overwrite=true", nil)
			r.h.fsB.copy(req.Context(), answer, req, &operation.StorageOption{})
			return answerError(answer, http.StatusNoContent)
		}},
		{"resumable upload", func(r *linkedRound, x string) error {
			answer := httptest.NewRecorder()
			if err := r.h.fsB.createEntryAtOwner(context.Background(), overwriting(r.dir, x, raceChunk("5,6400000001")), 255); err != nil {
				writeTusCompleteError(answer, fmt.Errorf("create final file entry: %w", err))
			}
			return answerError(answer, http.StatusOK)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLinkingFilers(t, newMapStore(t))
			r := h.newRound()
			x := r.nameOwnedBy("f", h.addrA)
			if err := r.create(h.addrA, &filer_pb.Entry{Name: x, Attributes: raceFileAttributes(), Chunks: raceChunk(oldChunk)}, false); err != nil {
				t.Fatal(err)
			}
			answered := h.fsA.noteSentWrite(util.NewFullPath(r.dir, x))
			if err := tc.write(r, x); !filer_pb.IsLockUnsettled(err) {
				t.Errorf("refused overwrite: %v", err)
			}
			if entry, err := h.fsA.filer.FindEntry(context.Background(), util.NewFullPath(r.dir, x)); err != nil || !readsChunk(entry, oldChunk) {
				t.Errorf("the file has %v, %v", entry, err)
			}
			answered(nil)
			if err := tc.write(r, x); err != nil {
				t.Errorf("overwrite after that: %v", err)
			}
		})
	}
}

// Two filers may wait for each other while their rings disagree, but not for
// good. A change that has waited too long is refused.
func TestSentWriteWaitEnds(t *testing.T) {
	limit := sentWriteWait
	sentWriteWait = 20 * time.Millisecond
	t.Cleanup(func() { sentWriteWait = limit })
	fs := newLinkingFilers(t, newMapStore(t)).fsA

	answered := fs.noteSentWrite("/d/x")
	for _, tc := range []struct {
		path  util.FullPath
		waits bool
	}{{"/d/x", true}, {"/d", true}, {"/d/x/y", true}, {"/d/xy", false}, {"/d/xy/z", false}, {"/d/w", false}} {
		start := time.Now()
		unlock, _, err := fs.lockEntryWrite("test", tc.path)
		if waited := time.Since(start) >= sentWriteWait; tc.waits && !waited {
			t.Errorf("%s did not wait", tc.path)
		}
		if tc.waits != filer_pb.IsLockUnsettled(err) {
			t.Errorf("%s: %v", tc.path, err)
		}
		if err == nil {
			unlock()
		}
	}
	answered(nil)
	if unlock, _, err := fs.lockEntryWrite("test", "/d/x"); err != nil {
		t.Errorf("the refused change left the path locked, or the write: %v", err)
	} else {
		unlock()
	}
}

// Without an answer the owner may still be making the write.
func TestSentWriteWhoseAnswerIsLost(t *testing.T) {
	limit := sentWriteWait
	sentWriteWait = 100 * time.Millisecond
	t.Cleanup(func() { sentWriteWait = limit })
	for _, tc := range []struct {
		name  string
		err   error
		waits bool
	}{
		{"made", nil, false},
		{"connection lost", status.Error(codes.Unavailable, "transport is closing"), true},
		{"wrapped", fmt.Errorf("create: %w", status.Error(codes.Unavailable, "transport is closing")), true},
		{"timed out", status.Error(codes.DeadlineExceeded, "late"), true},
		{"other owner", notWriteOwnerError("/d/x", "a:1"), false},
		{"turned down", filer_pb.LockUnsettledError("busy"), false},
		{"failed", errors.New("disk full"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := &FilerServer{entryLockTable: util.NewLockTable[util.FullPath]()}
			answered := fs.noteSentWrite("/d/x")
			start := time.Now()
			answered(tc.err)
			countsAsSent := sentWriteWait
			sentWriteWait = time.Minute
			defer func() { sentWriteWait = countsAsSent }()
			unlock, _, err := fs.lockEntryWrite("test", "/d/x")
			if err != nil {
				t.Fatal(err)
			}
			unlock()
			if waited := time.Since(start) >= countsAsSent; waited != tc.waits {
				t.Errorf("waited %v, want %v", waited, tc.waits)
			}
		})
	}
}
