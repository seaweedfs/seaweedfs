package s3tables

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_objectlock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type bucketLookup struct {
	filer_pb.SeaweedFilerClient
	bucket *filer_pb.Entry
	err    error
}

func (b bucketLookup) LookupDirectoryEntry(_ context.Context, in *filer_pb.LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if b.err != nil {
		return nil, b.err
	}
	if in.Directory != TablesPath || in.Name != b.bucket.Name {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: b.bucket}, nil
}

func TestApplyDefaultRetention(t *testing.T) {
	lake := &filer_pb.Entry{Name: "lake", Extended: map[string][]byte{
		s3_constants.ExtObjectLockEnabledKey:     []byte(s3_constants.ObjectLockEnabled),
		s3_constants.ExtObjectLockDefaultModeKey: []byte(s3_constants.RetentionModeGovernance),
		s3_constants.ExtObjectLockDefaultDaysKey: []byte("30"),
	}}
	for name, tc := range map[string]struct {
		client bucketLookup
		dir    string
		locked bool
		err    bool
	}{
		"table directory":      {bucketLookup{bucket: lake}, "/buckets/lake/ns/t/data", true, false},
		"bucket root":          {bucketLookup{bucket: lake}, "/buckets/lake", true, false},
		"no default retention": {bucketLookup{bucket: &filer_pb.Entry{Name: "lake"}}, "/buckets/lake/ns/t/data", false, false},
		"missing bucket":       {bucketLookup{bucket: lake}, "/buckets/other/ns/t/data", false, false},
		"outside the buckets":  {bucketLookup{err: status.Error(codes.Unavailable, "down")}, "/topics/lake", false, false},
		"unreadable bucket":    {bucketLookup{err: status.Error(codes.Unavailable, "down")}, "/buckets/lake/ns/t/data", false, true},
	} {
		t.Run(name, func(t *testing.T) {
			entry := &filer_pb.Entry{Name: "f"}
			err := ApplyDefaultRetention(context.Background(), tc.client, tc.dir, entry)
			require.Equal(t, tc.err, err != nil, "%v", err)
			require.Equal(t, tc.locked, s3_objectlock.EntryHasActiveLock(entry, time.Now().AddDate(0, 0, 29)))
			require.False(t, s3_objectlock.EntryHasActiveLock(entry, time.Now().AddDate(0, 0, 31)))
		})
	}
}
