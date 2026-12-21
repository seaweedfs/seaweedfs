package distributed_lock

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/stretchr/testify/require"
)

// A policy write and a commit racing through two filers both land on an
// unmarked table, whose writes go to the path's write owner. The two filers
// keep separate stores, so a write that would mark the table, which must name
// the table lock, is refused as STORE_NOT_SHARED through either filer and
// changes nothing.
func TestCatalogMutationAcrossFilers(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-filer integration test in short mode")
	}
	cluster := startDistributedLockCluster(t)
	clients := []filer_pb.SeaweedFilerClient{cluster.filerClient(t, 0), cluster.filerClient(t, 1)}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	const name = "t"
	dir := s3tables.GetNamespacePath("catalogbkt", "ns")
	tablePath := s3tables.GetTablePath("catalogbkt", "ns", name)
	require.NoError(t, filer_pb.CreateEntry(ctx, clients[0], &filer_pb.CreateEntryRequest{
		Directory: dir,
		Entry: &filer_pb.Entry{
			Name:        name,
			IsDirectory: true,
			Attributes:  &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), FileMode: uint32(0755 | os.ModeDir)},
			Extended: map[string][]byte{
				s3tables.ExtendedKeyMetadata:  []byte(`{"name":"t","namespace":"ns","format":"ICEBERG"}`),
				s3tables.ExtendedKeyEntryType: []byte(s3tables.EntryTypeTable),
			},
		},
	}))
	lookup := func(client filer_pb.SeaweedFilerClient) *filer_pb.Entry {
		resp, err := client.LookupDirectoryEntry(ctx, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		require.NoError(t, err)
		return resp.Entry
	}
	// A plain create stays on filer 0; filer 1 sees it once it aggregates the event.
	require.Eventually(t, func() bool {
		_, err := filer_pb.LookupEntry(ctx, clients[1], &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		return err == nil
	}, 20*time.Second, 100*time.Millisecond, "table entry visible via filer 1")

	const writes = 5
	var wg sync.WaitGroup
	write := func(client filer_pb.SeaweedFilerClient, key string) {
		defer wg.Done()
		for i := 1; i <= writes; i++ {
			err := s3tables.MutateCatalogEntry(ctx, client, tablePath, nil, func(entry *filer_pb.Entry) error {
				n, _ := strconv.Atoi(string(entry.Extended[key]))
				entry.Extended[key] = []byte(strconv.Itoa(n + 1))
				return nil
			})
			require.NoError(t, err, "write %d of %s", i, key)
		}
	}
	wg.Add(2)
	go write(clients[0], s3tables.ExtendedKeyPolicy)
	go write(clients[1], s3tables.ExtendedKeyMetadataVersion)
	wg.Wait()
	for via, client := range clients {
		require.Eventually(t, func() bool {
			entry := lookup(client)
			return string(entry.Extended[s3tables.ExtendedKeyPolicy]) == strconv.Itoa(writes) &&
				string(entry.Extended[s3tables.ExtendedKeyMetadataVersion]) == strconv.Itoa(writes)
		}, 20*time.Second, 200*time.Millisecond, "both writers' changes via filer %d", via)
	}

	for via, client := range clients {
		err := s3tables.MutateCatalogEntry(ctx, client, tablePath, nil, func(entry *filer_pb.Entry) error {
			entry.Extended[filer_pb.ExtLockRequiredKey] = []byte(fmt.Sprintf("s3tables.table.across-filers.%d", via))
			return nil
		})
		require.ErrorIs(t, err, filer_pb.ErrStoreNotShared, "mark via filer %d", via)
		require.NotContains(t, lookup(clients[0]).Extended, filer_pb.ExtLockRequiredKey)
	}
}
