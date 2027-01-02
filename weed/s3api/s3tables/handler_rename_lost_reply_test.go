package s3tables

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type brokenWrite int

const (
	callerLeaves   brokenWrite = iota // the filer applies the write, the caller is gone by then
	replyLost                         // applied, the reply is lost
	replyLostBlind                    // applied, the reply is lost and so is the next lookup
	requestLost                       // never applied
	landsLate                         // reported failed, applied ahead of the next write
	filerGone                         // applied, and no call gets an answer from then on
)

// brokenWriteClient breaks the nth update of an entry.
type brokenWriteClient struct {
	filer_pb.SeaweedFilerClient
	nth, calls int
	how        brokenWrite
	cancel     context.CancelFunc
	late       *filer_pb.UpdateEntryRequest
	blind      bool
}

var errConnectionLost = status.Error(codes.Unavailable, "connection lost")

func (c *brokenWriteClient) gone() bool {
	return c.how == filerGone && c.calls >= c.nth
}

func (c *brokenWriteClient) UpdateEntry(ctx context.Context, in *filer_pb.UpdateEntryRequest, opts ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	if c.gone() {
		return nil, errConnectionLost
	}
	if late := c.late; late != nil {
		c.late = nil
		_, _ = c.SeaweedFilerClient.UpdateEntry(context.Background(), late)
	}
	if c.calls++; c.calls != c.nth {
		return c.SeaweedFilerClient.UpdateEntry(ctx, in, opts...)
	}
	switch c.how {
	case requestLost:
	case landsLate:
		c.late = in
	default:
		resp, err := c.SeaweedFilerClient.UpdateEntry(context.Background(), in, opts...)
		if c.how == callerLeaves {
			c.cancel()
			if ctx.Err() != nil {
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			return resp, err
		}
		c.blind = c.how == replyLostBlind
	}
	return nil, errConnectionLost
}

func (c *brokenWriteClient) LookupDirectoryEntry(ctx context.Context, in *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if c.gone() || c.blind {
		c.blind = false
		return nil, errConnectionLost
	}
	return c.SeaweedFilerClient.LookupDirectoryEntry(ctx, in, opts...)
}

func (c *brokenWriteClient) DeleteEntry(ctx context.Context, in *filer_pb.DeleteEntryRequest, opts ...grpc.CallOption) (*filer_pb.DeleteEntryResponse, error) {
	if c.gone() {
		return nil, errConnectionLost
	}
	return c.SeaweedFilerClient.DeleteEntry(ctx, in, opts...)
}

func renameBreaking(t *testing.T, m *Manager, fs *s3tablestest.MemFiler, nth int, how brokenWrite) error {
	t.Helper()
	ctx, cancel := context.WithCancel(assignedCtx())
	defer cancel()
	client := &brokenWriteClient{SeaweedFilerClient: fs.Client, nth: nth, how: how, cancel: cancel}
	err := m.Execute(ctx, NewManagerClient(client), "RenameTable", renameTToT2(t, ""), nil, "")
	require.GreaterOrEqual(t, client.calls, nth, "the rename has no such write")
	return err
}

// Whichever write of a rename goes unanswered, the table is found under one
// name, and neither name keeps a mark.
func TestRenameTableUnansweredWriteKeepsTheTable(t *testing.T) {
	const sourceClaim, destClaim, sourceClear, destPublish, claimRelease = 1, 2, 3, 4, 5
	for how, name := range map[brokenWrite]string{
		callerLeaves: "caller leaves", replyLost: "reply lost", replyLostBlind: "reply and lookup lost",
		requestLost: "request lost", landsLate: "lands late",
	} {
		for nth := sourceClaim; nth <= claimRelease; nth++ {
			if nth == sourceClaim && how == landsLate {
				continue // no write follows that it could be ahead of
			}
			t.Run(fmt.Sprintf("%s/%d", name, nth), func(t *testing.T) {
				fs, m := startRenameManager(t)
				err := renameBreaking(t, m, fs, nth, how)

				survivor, absent := "t2", "t"
				if err != nil {
					survivor, absent = "t", "t2"
				}
				_, getErr := runGetTable(t, m, fs, "ns", survivor)
				assert.NoError(t, getErr, "the table must be found, rename: %v", err)
				_, getErr = runGetTable(t, m, fs, "ns", absent)
				assert.Error(t, getErr, "the table must have one name")
				for _, name := range []string{"t", "t2"} {
					if entry := fs.Get(GetNamespacePath(renameTestBucket, "ns"), name); entry != nil {
						assert.NotContains(t, entry.Extended, ExtendedKeyDeleting, name)
					}
				}
				if how == replyLost || how == callerLeaves && nth >= sourceClear {
					assert.NoError(t, err, "a write that landed does not fail the rename")
				}
				if nth == claimRelease {
					assert.NoError(t, err)
				}
			})
		}
	}
}

// The record of a table with row ingestion is written by conditional creates
// under its lock, and is kept the same way.
func TestRenameIngestTableUnansweredClearKeepsTheTable(t *testing.T) {
	fs, m := startRenameManager(t)
	markTable(t, fs, true)
	ctx, cancel := context.WithCancel(assignedCtx())
	defer cancel()
	var lost atomic.Bool
	fs.AfterCreate(func(req *filer_pb.CreateEntryRequest, _ *filer_pb.CreateEntryResponse) error {
		if req.Condition == nil || req.Entry.Name != "t" || req.Entry.Extended[ExtendedKeyMetadata] != nil || lost.Swap(true) {
			return nil
		}
		cancel()
		return errConnectionLost
	})
	t.Cleanup(func() { fs.AfterCreate(nil) })

	err := m.Execute(ctx, NewManagerClient(fs.Client), "RenameTable", renameTToT2(t, ""), nil, "")
	require.Error(t, err)
	require.True(t, lost.Load())
	_, err = runGetTable(t, m, fs, "ns", "t")
	assert.NoError(t, err, "the table must be found")
	assert.NotContains(t, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t").Extended, ExtendedKeyDeleting)
	assert.Nil(t, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t2"))
}

// With the filer gone there is nothing to settle the rename with, but one of
// the names still holds the record.
func TestRenameTableFilerGoneKeepsTheRecord(t *testing.T) {
	for nth := 1; nth <= 5; nth++ {
		t.Run(fmt.Sprint(nth), func(t *testing.T) {
			fs, m := startRenameManager(t)
			_ = renameBreaking(t, m, fs, nth, filerGone)
			held := 0
			for _, name := range []string{"t", "t2"} {
				if entry := fs.Get(GetNamespacePath(renameTestBucket, "ns"), name); entry != nil && len(entry.Extended[ExtendedKeyMetadata]) > 0 {
					held++
				}
			}
			assert.NotZero(t, held, "the record is gone from both names")
		})
	}
}

// A destination that went live is taken back only once the source holds the
// record again.
func TestRenameTableFailedRestoreKeepsTheDestination(t *testing.T) {
	fs, m := startRenameManager(t)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	bucketPath := GetTableBucketPath(renameTestBucket)
	published := func() bool {
		entry := fs.Get(nsPath, "t2")
		return entry != nil && entry.Extended[ExtendedKeyMetadata] != nil && !isUnfinishedCreate(entry.Extended)
	}
	// The namespace is claimed by a delete once the destination is live, and
	// the source cannot be written from then on.
	fs.OnLookup = func(dir, name string) {
		if dir == bucketPath && name == "ns" && published() {
			fs.Get(bucketPath, "ns").Extended[ExtendedKeyDeleting] = []byte("token")
		}
	}
	client := &refusingWriteClient{SeaweedFilerClient: fs.Client, refuse: func(in *filer_pb.UpdateEntryRequest) bool {
		return in.Entry.Name == "t" && published()
	}}
	err := m.Execute(assignedCtx(), NewManagerClient(client), "RenameTable", renameTToT2(t, ""), nil, "")
	require.Error(t, err)
	dest := fs.Get(nsPath, "t2")
	require.NotNil(t, dest, "the only record must stay")
	assert.NotEmpty(t, dest.Extended[ExtendedKeyMetadata])
}

type refusingWriteClient struct {
	filer_pb.SeaweedFilerClient
	refuse func(in *filer_pb.UpdateEntryRequest) bool
}

func (c *refusingWriteClient) UpdateEntry(ctx context.Context, in *filer_pb.UpdateEntryRequest, opts ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	if c.refuse(in) {
		return nil, errConnectionLost
	}
	return c.SeaweedFilerClient.UpdateEntry(ctx, in, opts...)
}
