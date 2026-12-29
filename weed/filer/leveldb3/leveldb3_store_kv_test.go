package leveldb

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestDropInodePointersOfManyFiles(t *testing.T) {
	store := openLevelDB3(t, t.TempDir())
	inBucket, outside := filer.WithKvPath(context.Background(), "/buckets/b/f"), context.Background()
	marshal := func(row *filer_pb.InodeRow) []byte {
		value, err := proto.Marshal(row)
		require.NoError(t, err)
		return value
	}
	pointer, other := marshal(&filer_pb.InodeRow{BucketInode: 7}), marshal(&filer_pb.InodeRow{BucketInode: 8})
	const files = 2500
	for i := uint64(1); i <= files; i++ {
		key := filer.InodeRowKey(i)
		row := &filer_pb.InodeRow{Path: []byte("/f"), BucketInode: 7}
		if i == 3 {
			row.BucketInode = 0
		}
		require.NoError(t, store.KvPut(inBucket, key, marshal(row)))
		switch i {
		case 1:
			require.NoError(t, store.KvPut(outside, key, other))
		case 2: // was never written
		default:
			require.NoError(t, store.KvPut(outside, key, pointer))
		}
	}
	require.NoError(t, store.DropInodePointers(context.Background(), "/buckets/b", pointer))
	for i := uint64(1); i <= files; i++ {
		_, err := store.KvGet(outside, filer.InodeRowKey(i))
		if i == 1 || i == 3 {
			require.NoError(t, err, "file %d", i)
		} else {
			require.ErrorIs(t, err, filer.ErrKvNotFound, "file %d", i)
		}
		_, err = store.KvGet(inBucket, filer.InodeRowKey(i))
		require.NoError(t, err)
	}
}
