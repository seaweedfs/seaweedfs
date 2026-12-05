package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestCutVerificationTimeoutRetriesTheIndividualLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int64
		var elapsed time.Duration
		_, _, err := c1Cut(t, func(w *c1Remote) func(context.Context, storage.ChunkHeadVersion, storage.ChunkHead) error {
			return func(ctx context.Context, e storage.ChunkHeadVersion, n storage.ChunkHead) error {
				w.ff.slowLookup = func(p string) time.Duration {
					if strings.Contains(p, "/pool/") && calls.Add(1) == 1 {
						return 31 * time.Second
					}
					return 0
				}
				start := time.Now()
				err := w.LayoutRemote.CheckCommit(ctx, e, n)
				elapsed = time.Since(start)
				return err
			}
		})
		if err != nil || elapsed != storage.CutRequestTimeout {
			t.Fatalf("verification call must time out and retry within the cut window: elapsed=%s calls=%d err=%v", elapsed, calls.Load(), err)
		}
	})
}

type deadlineVerificationObjects struct {
	layout.ObjectStore
	calls int
}

func (s *deadlineVerificationObjects) Stat(ctx context.Context, rel string) (layout.ObjectMeta, bool, error) {
	s.calls++
	if s.calls == 1 {
		<-ctx.Done()
		return layout.ObjectMeta{}, false, fmt.Errorf("filer lookup: %w", status.Error(codes.DeadlineExceeded, "lookup expired"))
	}
	return layout.ObjectMeta{Session: "kept"}, true, nil
}
func TestCutVerificationRetriesTheProductionGRPCDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := storage.WithCutProgressWindow(context.Background(), time.Minute)
		defer cancel()
		calls := &deadlineVerificationObjects{}
		meta, found, err := (cutVerificationObjects{calls}).Stat(ctx, "object")
		if err != nil || !found || meta.Session != "kept" || calls.calls != 2 {
			t.Fatalf("GRPC deadline lost retry: meta=%+v found=%t err=%v calls=%d", meta, found, err, calls.calls)
		}
	})
}

type progressingVerificationObjects struct {
	layout.ObjectStore
	volume   layout.VolumeID
	calls    atomic.Int64
	adopt    bool
	conflict bool
}

func (s *progressingVerificationObjects) Stat(ctx context.Context, rel string) (layout.ObjectMeta, bool, error) {
	delay := 2 * time.Millisecond
	if s.conflict {
		delay = 400 * time.Millisecond
	}
	select {
	case <-time.After(delay):
		s.calls.Add(1)
		session := "verify"
		if s.adopt || s.conflict {
			session = "previous"
		}
		return layout.ObjectMeta{Volume: s.volume, Session: session}, true, nil
	case <-ctx.Done():
		return layout.ObjectMeta{}, false, ctx.Err()
	}
}

func (s *progressingVerificationObjects) Reuse(ctx context.Context, rel string, expect layout.ObjectMeta, session string) error {
	if s.conflict {
		return layout.ErrPrecondition
	}
	return nil
}

func TestCutVerification262144ObjectsAfterUploadRenewsTheWindow(t *testing.T) {
	for _, adopt := range []bool{false, true} {
		t.Run(fmt.Sprintf("adopt=%t", adopt), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				volume := layout.VolumeID{1}
				next := make(map[uint64]layout.Ref, 262144)
				for i := uint64(0); i < 262144; i++ {
					next[i] = layout.Ref{Owner: "v1", OwnerID: volume, Chunk: layout.NameChunk(i, []byte("captured"))}
				}
				me := layout.HolderID{Epoch: 3, Holder: "holder", ClaimID: "claim"}
				head := layout.Head{Gen: 1, VolumeID: volume, Epoch: me.Epoch, Holder: me.Holder, ClaimID: me.ClaimID, Activity: layout.Activity{Kind: layout.ActSnap, Session: "verify"}}
				objects := &progressingVerificationObjects{volume: volume, adopt: adopt}
				ctx, cancel := storage.WithCutProgressWindow(context.Background(), time.Second)
				defer cancel()
				start := time.Now()
				// No payload completes during this check: only proved objects can
				// renew the window after the last upload.
				err := layout.CheckCommitObjects(ctx, head, cutVerificationObjects{objects}, "v1", me, layout.CommitRequest{Session: "verify", Next: next, Position: 1, State: layout.StateLive})
				if err != nil || ctx.Err() != nil || objects.calls.Load() < 262144 || time.Since(start) <= time.Second {
					t.Fatalf("verification lost completed-object progress: calls=%d elapsed=%s err=%v cause=%v", objects.calls.Load(), time.Since(start), err, context.Cause(ctx))
				}
			})
		})
	}
}

func TestCutVerificationConflictedAdoptionsDoNotRenewTheWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		volume := layout.VolumeID{1}
		me := layout.HolderID{Epoch: 3, Holder: "holder", ClaimID: "claim"}
		head := layout.Head{Gen: 1, VolumeID: volume, Epoch: me.Epoch, Holder: me.Holder, ClaimID: me.ClaimID, Activity: layout.Activity{Kind: layout.ActSnap, Session: "verify"}}
		next := map[uint64]layout.Ref{0: {Owner: "v1", OwnerID: volume, Chunk: layout.NameChunk(0, []byte("captured"))}}
		objects := &progressingVerificationObjects{volume: volume, conflict: true}
		ctx, cancel := storage.WithCutProgressWindow(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		err := layout.CheckCommitObjects(ctx, head, cutVerificationObjects{objects}, "v1", me, layout.CommitRequest{Session: "verify", Next: next, Position: 1, State: layout.StateLive})
		if err == nil || !errors.Is(context.Cause(ctx), storage.ErrCutStalled) || time.Since(start) != time.Second {
			t.Fatalf("failed adoptions renewed progress: elapsed=%s err=%v cause=%v", time.Since(start), err, context.Cause(ctx))
		}
	})
}
