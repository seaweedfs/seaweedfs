package weed_server

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestScopeUnaryRenameAndLockBoundaries(t *testing.T) {
	h := newScopeHarness(t)
	c := h.client(scopedToken("alice", time.Hour, []string{aliceWS}, nil))

	expectScopeDenied(t, h, "AtomicRenameEntry", "cross-prefix unary rename", func() error {
		_, err := c.AtomicRenameEntry(scopeCtx(t), &filer_pb.AtomicRenameEntryRequest{
			OldDirectory: aliceWS,
			OldName:      "old",
			NewDirectory: bobWS,
			NewName:      "new",
		})
		return err
	})
	expectScopeDenied(t, h, "AtomicRenameEntry", "rename under a condition", func() error {
		_, err := c.AtomicRenameEntry(scopeCtx(t), &filer_pb.AtomicRenameEntryRequest{
			OldDirectory: aliceWS, OldName: "old", NewDirectory: aliceWS, NewName: "new",
			SourceCondition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
				Kind: filer_pb.WriteCondition_IF_EXTENDED_EXISTS, ExtKey: filer.ExtRemoteRenameSourceKey,
			}}},
		})
		return err
	})
	expectScopeDenied(t, h, "PosixLock", "cross-prefix unary lock", func() error {
		_, err := c.PosixLock(scopeCtx(t), &filer_pb.PosixLockRequest{Key: scopePosixLockKeyPrefix + bobWS + "/file"})
		return err
	})
}

// is_moved passes the scope: the handler acts on it only as the key's write
// owner, where the request gets every scope check below, so it buys a client
// nothing. The replication marker and the lock-cooling probe stay
// filer-internal.
func TestScopeAdmitsMovedAndRejectsInternalFlags(t *testing.T) {
	h := newScopeHarness(t)
	h.fake.putDir(aliceWS)
	c := h.client(scopedToken("alice", time.Hour, []string{aliceWS}, nil))

	expectScopeForwarded(t, h, "CreateEntry", "moved create", func() error {
		_, err := c.CreateEntry(scopeCtx(t), &filer_pb.CreateEntryRequest{
			Directory: aliceWS, Entry: &filer_pb.Entry{Name: "file"}, IsMoved: true,
		})
		return err
	})
	expectScopeForwarded(t, h, "UpdateEntry", "moved update", func() error {
		_, err := c.UpdateEntry(scopeCtx(t), &filer_pb.UpdateEntryRequest{
			Directory: aliceWS, Entry: &filer_pb.Entry{Name: "file"}, IsMoved: true,
		})
		return err
	})
	expectScopeForwarded(t, h, "DeleteEntry", "moved delete", func() error {
		_, err := c.DeleteEntry(scopeCtx(t), &filer_pb.DeleteEntryRequest{
			Directory: aliceWS, Name: "file", IsMoved: true,
		})
		return err
	})
	expectScopeForwarded(t, h, "PosixLock", "moved lock", func() error {
		_, err := c.PosixLock(scopeCtx(t), &filer_pb.PosixLockRequest{
			Key:     scopePosixLockKeyPrefix + aliceWS + "/file",
			Op:      filer_pb.PosixLockOp_TRY_LOCK,
			IsMoved: true,
		})
		return err
	})
	// The grant still binds a moved request.
	expectScopeDenied(t, h, "DeleteEntry", "moved delete outside the grant", func() error {
		_, err := c.DeleteEntry(scopeCtx(t), &filer_pb.DeleteEntryRequest{
			Directory: bobWS, Name: "file", IsMoved: true,
		})
		return err
	})

	expectScopeDenied(t, h, "CreateEntry", "create from another cluster", func() error {
		_, err := c.CreateEntry(scopeCtx(t), &filer_pb.CreateEntryRequest{
			Directory: aliceWS, Entry: &filer_pb.Entry{Name: "file"}, IsFromOtherCluster: true,
		})
		return err
	})
	expectScopeDenied(t, h, "UpdateEntry", "update from another cluster", func() error {
		_, err := c.UpdateEntry(scopeCtx(t), &filer_pb.UpdateEntryRequest{
			Directory: aliceWS, Entry: &filer_pb.Entry{Name: "file"}, IsFromOtherCluster: true,
		})
		return err
	})
	expectScopeDenied(t, h, "DeleteEntry", "delete from another cluster", func() error {
		_, err := c.DeleteEntry(scopeCtx(t), &filer_pb.DeleteEntryRequest{
			Directory: aliceWS, Name: "file", IsFromOtherCluster: true,
		})
		return err
	})
	expectScopeDenied(t, h, "PosixLock", "cooling-probe lock", func() error {
		_, err := c.PosixLock(scopeCtx(t), &filer_pb.PosixLockRequest{
			Key:          scopePosixLockKeyPrefix + aliceWS + "/file",
			CoolingProbe: true,
		})
		return err
	})
	expectScopeDenied(t, h, "PosixLock", "moved cooling-probe lock", func() error {
		_, err := c.PosixLock(scopeCtx(t), &filer_pb.PosixLockRequest{
			Key:          scopePosixLockKeyPrefix + aliceWS + "/file",
			IsMoved:      true,
			CoolingProbe: true,
		})
		return err
	})
}

func TestScopeRejectsConditionsOnRemoteRenameSource(t *testing.T) {
	h := newScopeHarness(t)
	c := h.client(scopedToken("alice", time.Hour, []string{aliceWS}, nil))
	guess := []byte("/buckets/other/file")
	notEqual := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
		Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: filer.ExtRemoteRenameSourceKey, ExtValue: string(guess),
	}}}

	expectScopeDenied(t, h, "CreateEntry", "create conditioned on the marker", func() error {
		_, err := c.CreateEntry(scopeCtx(t), &filer_pb.CreateEntryRequest{
			Directory: aliceWS, Entry: &filer_pb.Entry{Name: "file"}, Condition: notEqual,
		})
		return err
	})
	expectScopeDenied(t, h, "UpdateEntry", "update conditioned on the marker", func() error {
		_, err := c.UpdateEntry(scopeCtx(t), &filer_pb.UpdateEntryRequest{
			Directory: aliceWS, Entry: &filer_pb.Entry{Name: "file"}, Condition: notEqual,
		})
		return err
	})
	expectScopeDenied(t, h, "UpdateEntry", "update gated on the marker", func() error {
		_, err := c.UpdateEntry(scopeCtx(t), &filer_pb.UpdateEntryRequest{
			Directory: aliceWS, Entry: &filer_pb.Entry{Name: "file"},
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
				Kind: filer_pb.WriteCondition_IF_EXTENDED_TIME_ELAPSED, ExtKey: "client.expiry",
				GateKey: filer.ExtRemoteRenameSourceKey, GateValue: string(guess),
			}}},
		})
		return err
	})
	expectScopeDenied(t, h, "UpdateEntry", "update expecting the marker", func() error {
		_, err := c.UpdateEntry(scopeCtx(t), &filer_pb.UpdateEntryRequest{
			Directory: aliceWS, Entry: &filer_pb.Entry{Name: "file"},
			ExpectedExtended: map[string][]byte{filer.ExtRemoteRenameSourceKey: guess},
		})
		return err
	})
	expectScopeDenied(t, h, "DeleteEntry", "delete expecting the marker", func() error {
		_, err := c.DeleteEntry(scopeCtx(t), &filer_pb.DeleteEntryRequest{
			Directory: aliceWS, Name: "file",
			ExpectedExtended: map[string][]byte{filer.ExtRemoteRenameSourceKey: guess},
		})
		return err
	})
}
