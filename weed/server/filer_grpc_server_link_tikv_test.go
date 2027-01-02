//go:build tikv

package weed_server

import (
	"context"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// TiKV refuses one of two commits that change the record of a linked file at the same
// time. That write runs again and goes through, and the next one takes the lock that the
// filers share, so that it does not meet anybody.
func TestWriteThatMeetsAnotherAtALinkedFileHasTheNextOneLockIt(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(r *linkedRound, name string) error
		names int32 // that it adds
	}{
		{"unlink", func(r *linkedRound, name string) error { return r.unlink(r.h.addrA, name) }, -1},
		{"new name", func(r *linkedRound, name string) error {
			source, err := r.lookup(r.h.addrA, name)
			if err != nil {
				return err
			}
			return r.addName(r.h.addrA, source, r.nameOwnedBy("new", r.h.addrA))
		}, 1},
		{"update", func(r *linkedRound, name string) error {
			for {
				stored, err := r.lookup(r.h.addrA, name)
				if err != nil {
					return err
				}
				changed := proto.Clone(stored).(*filer_pb.Entry)
				changed.Attributes.Mtime++
				err = r.call(r.h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
					_, err := client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: r.dir, Entry: changed})
					return err
				})
				if status.Code(err) != codes.FailedPrecondition { // else the file is another one by now
					return err
				}
			}
		}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newLinkingFilers(t, newMockTiKVStore(t))
			r := h.newRound() // has the names x and y
			mine, next, theirs := r.nameOwnedBy("mine", h.addrA), r.nameOwnedBy("next", h.addrA), r.nameOwnedBy("theirs", h.addrB)
			for _, name := range []string{mine, next, theirs} {
				if err := r.link(h.addrA, "x", name); err != nil {
					t.Fatal(err)
				}
			}
			var locks atomic.Int64
			h.fsA.filer.SetLinkLock(func(ctx context.Context, id filer.HardLinkId) (func(), func() bool, error) {
				locks.Add(1)
				return h.fsA.lockLinkOnRing(ctx, id)
			})

			pause := newPausePoint("", r.linkId)
			h.storeA.gate.Store(pause)
			done := make(chan error, 1)
			go func() { done <- tc.write(r, mine) }()
			<-pause.reached
			if err := r.unlink(h.addrB, theirs); err != nil {
				t.Error(err)
			}
			if n := locks.Load(); n != 0 {
				t.Errorf("the lock was taken %d times before they met", n)
			}
			close(pause.resume)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			before := locks.Load()
			if err := r.unlink(h.addrA, next); err != nil {
				t.Fatal(err)
			}
			if locks.Load() == before {
				t.Error("the next write did not take the lock")
			}
			if count, want := r.recordedCount(), 3+tc.names; count != want {
				t.Errorf("the record counts %d names, want %d", count, want)
			}
		})
	}
}
