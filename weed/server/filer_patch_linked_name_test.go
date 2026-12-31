package weed_server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// recordHookStore calls hooks around the reads and writes of hard link records.
type recordHookStore struct {
	filer.FilerStore
	afterRead, beforeWrite atomic.Pointer[func(key []byte)]
}

func (s *recordHookStore) KvGet(ctx context.Context, key []byte) ([]byte, error) {
	value, err := s.FilerStore.KvGet(ctx, key)
	if hook := s.afterRead.Load(); hook != nil {
		(*hook)(key)
	}
	return value, err
}

func (s *recordHookStore) KvPut(ctx context.Context, key []byte, value []byte) error {
	if hook := s.beforeWrite.Load(); hook != nil {
		(*hook)(key)
	}
	return s.FilerStore.KvPut(ctx, key, value)
}

// writesFromEntry are made from the entry they looked up at x.
var writesFromEntry = []struct {
	name  string
	write func(ctx context.Context, client filer_pb.SeaweedFilerClient, r *linkedRound) error
	done  func(entry *filer_pb.Entry) bool
}{
	{"transaction patch", func(ctx context.Context, client filer_pb.SeaweedFilerClient, r *linkedRound) error {
		return r.patch(ctx, client, "x")
	}, isPatched},
	{"patch in a longer transaction", func(ctx context.Context, client filer_pb.SeaweedFilerClient, r *linkedRound) error {
		return r.patch(ctx, client, "x", "missing")
	}, isPatched},
	{"append", func(ctx context.Context, client filer_pb.SeaweedFilerClient, r *linkedRound) error {
		resp, err := client.AppendToEntry(ctx, &filer_pb.AppendToEntryRequest{Directory: r.dir, EntryName: "x", Chunks: raceChunk("4,0100000001")})
		if err == nil && (len(resp.GetEntry().GetChunks()) != 2 || resp.LogTsNs == 0) {
			err = fmt.Errorf("answered with %v", resp)
		}
		return err
	}, func(entry *filer_pb.Entry) bool { return len(entry.Chunks) == 2 }},
}

func isPatched(entry *filer_pb.Entry) bool { return string(entry.Extended["patched"]) == "1" }

// patchRequest patches names in one transaction.
func (r *linkedRound) patchRequest(names ...string) *filer_pb.ObjectTransactionRequest {
	req := &filer_pb.ObjectTransactionRequest{LockKey: r.dir + "/x"}
	for _, name := range names {
		req.Mutations = append(req.Mutations, &filer_pb.ObjectMutation{
			Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: r.dir, Name: name, SetExtended: map[string][]byte{"patched": []byte("1")},
		})
	}
	return req
}

func (r *linkedRound) patch(ctx context.Context, client filer_pb.SeaweedFilerClient, names ...string) error {
	resp, err := client.ObjectTransaction(ctx, r.patchRequest(names...))
	if err == nil && resp.Error != "" {
		err = errors.New(resp.Error)
	}
	return err
}

// checkBothWrites checks that both names have what done looks for and the
// version that another write stored.
func (r *linkedRound) checkBothWrites(done func(entry *filer_pb.Entry) bool) {
	r.h.t.Helper()
	for _, addr := range []pb.ServerAddress{r.h.addrA, r.h.addrB} {
		for _, name := range []string{"x", "y"} {
			entry, err := r.lookup(addr, name)
			if err != nil {
				r.h.t.Fatal(err)
			}
			if string(entry.Extended["version"]) != "2" {
				r.h.t.Errorf("%s: the write through the other name is gone: %v", name, entry.Extended)
			}
			if !done(entry) {
				r.h.t.Errorf("%s: not written: %v", name, entry)
			}
		}
	}
	if count := r.recordedCount(); count != 2 {
		r.h.t.Errorf("the file has two names, its record counts %d", count)
	}
}

// A write made from the entry it looked up keeps what is written meanwhile
// through another name of the hard-linked file, on this filer or on another.
func TestWriteFromEntryKeepsAWriteThroughAnotherName(t *testing.T) {
	for _, tc := range writesFromEntry {
		for _, other := range []string{"same filer", "another filer"} {
			t.Run(tc.name+" "+other, func(t *testing.T) {
				store := &recordHookStore{FilerStore: newMapStore(t)}
				h := newLinkingFilers(t, store)
				fs := h.fsA
				if other == "another filer" {
					fs = h.fsB
				}
				r := h.newRound()
				changed, err := r.lookup(h.addrA, "y")
				if err != nil {
					t.Fatal(err)
				}
				changed = proto.Clone(changed).(*filer_pb.Entry)
				changed.Extended = map[string][]byte{"version": []byte("2")}

				var landed, unlocked atomic.Bool
				afterRead := func(key []byte) {
					if bytes.Equal(key, r.linkId) && landed.CompareAndSwap(false, true) {
						if _, err := fs.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: r.dir, Entry: changed}); err != nil {
							t.Errorf("update y: %v", err)
						}
						beforeWrite := func(key []byte) {
							if !bytes.Equal(key, r.linkId) {
								return
							}
							h.fsA.linkLockOnce.Do(func() { h.fsA.linkLockTable = util.NewLockTable[string]() })
							if lock, acquired := h.fsA.linkLockTable.TryAcquireLock("test", string(key), util.ExclusiveLock); acquired {
								h.fsA.linkLockTable.ReleaseLock(string(key), lock)
								unlocked.Store(true)
							}
						}
						store.beforeWrite.Store(&beforeWrite)
					}
				}
				store.afterRead.Store(&afterRead)
				if err := r.call(h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
					return tc.write(ctx, client, r)
				}); err != nil {
					t.Fatal(err)
				}
				store.afterRead.Store(nil)
				store.beforeWrite.Store(nil)

				if !landed.Load() {
					t.Fatal("the other write did not run")
				}
				if unlocked.Load() {
					t.Error("the file was written without its lock")
				}
				r.checkBothWrites(tc.done)
			})
		}
	}
}

// A patch that did not get the file's lock wrote nothing: sent again, it runs.
func TestPatchWithoutTheLinkLockMayBeSentAgain(t *testing.T) {
	h := newLinkingFilers(t, newMapStore(t))
	r := h.newRound()
	patch := func() (resp *filer_pb.ObjectTransactionResponse, err error) {
		err = r.call(h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) (err error) {
			resp, err = client.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{
				LockKey: r.dir + "/x", RequestId: "again",
				Mutations: []*filer_pb.ObjectMutation{{
					Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: r.dir, Name: "x", SetExtended: map[string][]byte{"patched": []byte("1")},
				}},
			})
			return err
		})
		return resp, err
	}
	h.fsA.filer.SetLinkLock(func(context.Context, filer.HardLinkId) (func(), func() bool, error) {
		return nil, nil, errors.New("no lock")
	})
	if resp, err := patch(); status.Code(err) != codes.Unavailable {
		t.Fatalf("patched without the lock: %v, %v", resp, err)
	}
	h.fsA.filer.SetLinkLock(h.fsA.lockLinkOnRing)
	if resp, err := patch(); err != nil || resp.Error != "" {
		t.Fatalf("sent again: %v, %v", resp, err)
	}
	if entry, err := r.lookup(h.addrA, "y"); err != nil || string(entry.Extended["patched"]) != "1" {
		t.Errorf("not patched: %v, %v", entry, err)
	}
}

// Whoever has the second file may be waiting for the first.
func TestWaitForASecondLinkEnds(t *testing.T) {
	t.Parallel()
	fs := &FilerServer{filer: newRenameTestFiler(t, newRenameTestStore())}
	first, second := filer.NewHardLinkId(), filer.NewHardLinkId()
	holding, unlockFirst, err := fs.lockLinkWrite(context.Background(), "both", first)
	if err != nil {
		t.Fatal(err)
	}
	defer unlockFirst()
	_, unlockSecond, err := fs.lockLinkWrite(context.Background(), "holder", second)
	if err != nil {
		t.Fatal(err)
	}
	defer unlockSecond()
	done := make(chan error, 1)
	go func() {
		_, _, err := fs.lockLinkWrite(holding, "both", second)
		done <- err
	}()
	select {
	case err := <-done:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("waited for a second file: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("still waiting for the second file")
	}
}

// On a store that refuses conflicting commits the filers share no lock: the
// write runs again on what another filer has committed meanwhile.
func TestWriteFromEntryRunsAgainOnAConflictRefusingStore(t *testing.T) {
	for _, tc := range writesFromEntry {
		t.Run(tc.name, func(t *testing.T) {
			r := newLinkingFilers(t, newLevelDB3Store(t)).newRound()
			if err := r.updateMeanwhile(func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
				return tc.write(ctx, client, r)
			}); err != nil {
				t.Fatal(err)
			}
			r.checkBothWrites(tc.done)
		})
	}
}

// Run again, a patch is held to its condition on what the other filer wrote.
func TestPatchRunAgainChecksItsCondition(t *testing.T) {
	r := newLinkingFilers(t, newLevelDB3Store(t)).newRound()
	var resp *filer_pb.ObjectTransactionResponse
	if err := r.updateMeanwhile(func(ctx context.Context, client filer_pb.SeaweedFilerClient) (err error) {
		req := r.patchRequest("x", "missing")
		req.Mutations[0].Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
			{Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: "version", ExtValue: "2"},
		}}
		resp, err = client.ObjectTransaction(ctx, req)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED || resp.FailedMutation == nil || *resp.FailedMutation != 0 {
		t.Errorf("answered with %v", resp)
	}
	r.checkBothWrites(func(entry *filer_pb.Entry) bool { return !isPatched(entry) })
}

// updateMeanwhile runs write through one filer, and stores a version of the file
// through the other right before write stores the file.
func (r *linkedRound) updateMeanwhile(write func(ctx context.Context, client filer_pb.SeaweedFilerClient) error) error {
	r.h.t.Helper()
	changed, err := r.lookup(r.h.addrA, "y")
	if err != nil {
		r.h.t.Fatal(err)
	}
	changed = proto.Clone(changed).(*filer_pb.Entry)
	changed.Extended = map[string][]byte{"version": []byte("2")}

	gate := newPausePoint("", r.linkId)
	r.h.storeA.gate.Store(gate)
	done := make(chan error, 1)
	go func() { done <- r.call(r.h.addrA, write) }()
	select {
	case <-gate.reached:
	case err := <-done:
		r.h.t.Fatalf("did not write the file: %v", err)
	}
	_, updateErr := r.h.fsB.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: r.dir, Entry: changed})
	close(gate.resume)
	err = <-done
	if updateErr != nil {
		r.h.t.Fatalf("update y: %v", updateErr)
	}
	return err
}
