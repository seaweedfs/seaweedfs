package weed_server

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestRecordsStayWithTheirBucket(t *testing.T) {
	master := &shardMaster{leaseMs: 60_000}
	address := startFakeMasterServerForLeaderLookup(t, master)
	filers := make([]*FilerServer, 2)
	for i := range filers {
		filers[i] = newShardTestFilerOn(t, address, newLevelDB3Store(t))
		filers[i].option.Host = pb.ServerAddress(strings.Replace(string(filers[i].option.Host), ":1.", fmt.Sprintf(":%d.", i+1), 1))
	}
	owner, copied := filers[0], filers[1]
	at := func(fs *FilerServer, call func(client filer_pb.SeaweedFilerClient) error) {
		t.Helper()
		require.NoError(t, pb.WithFilerClient(false, 0, fs.option.Host, fs.grpcDialOption, call))
	}
	put := func(fs *FilerServer, key, value, dir string) {
		t.Helper()
		at(fs, func(client filer_pb.SeaweedFilerClient) error {
			resp, err := client.KvPut(t.Context(), &filer_pb.KvPutRequest{Key: []byte(key), Value: []byte(value), Directory: dir})
			require.Empty(t, resp.GetError())
			return err
		})
	}
	get := func(fs *FilerServer, key, dir string) (value string) {
		t.Helper()
		at(fs, func(client filer_pb.SeaweedFilerClient) error {
			resp, err := client.KvGet(t.Context(), &filer_pb.KvGetRequest{Key: []byte(key), Directory: dir})
			require.Empty(t, resp.GetError())
			value = string(resp.GetValue())
			return err
		})
		return value
	}
	put(owner, "before", "of an older client", "")

	master.move(owner.option.Host, copied.option.Host)
	for _, fs := range filers {
		fs.startBucketLease(fs.masterCtx)
		go fs.followBucketOwners(fs.masterCtx)
		go fs.keepBucketCopies(fs.masterCtx)
	}
	_, err := owner.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: "/buckets/b", SkipCheckParentDirectory: true, Entry: &filer_pb.Entry{Name: "f", Attributes: raceFileAttributes()}})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return master.isUpToDate(copied) }, 20*time.Second, 20*time.Millisecond)

	put(copied, "k", "v", "/buckets/b")
	put(copied, "gone", "v", "/buckets/b/dir")
	put(owner, "gone", "", "/buckets/b/dir")
	put(copied, "k", "elsewhere", "")
	for _, fs := range filers {
		require.Equal(t, "v", get(fs, "k", "/buckets/b"))
		require.Empty(t, get(fs, "gone", "/buckets/b/dir"))
	}
	require.Equal(t, "of an older client", get(copied, "before", "/buckets/b"))
	require.Empty(t, get(owner, "k", ""))
	require.Equal(t, "elsewhere", get(copied, "k", ""))

	require.NoError(t, owner.handOver(t.Context(), "b", copied.option.Host, ""))
	require.NoError(t, copied.renewBucketLease(t.Context()))
	require.Equal(t, "v", get(copied, "k", "/buckets/b"))
}
