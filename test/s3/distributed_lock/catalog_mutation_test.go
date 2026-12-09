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

// A policy write and a commit racing through two filers both land, whether
// the table is marked, so its writes name the table lock, or not, so they go
// to the path's write owner.
func TestCatalogMutationAcrossFilers(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-filer integration test in short mode")
	}
	cluster := startDistributedLockCluster(t)
	clients := []filer_pb.SeaweedFilerClient{cluster.filerClient(t, 0), cluster.filerClient(t, 1)}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	for _, marked := range []bool{false, true} {
		name := fmt.Sprintf("t-marked-%v", marked)
		dir := s3tables.GetNamespacePath("catalogbkt", "ns")
		tablePath := s3tables.GetTablePath("catalogbkt", "ns", name)
		extended := map[string][]byte{
			s3tables.ExtendedKeyMetadata:  []byte(`{"name":"` + name + `","namespace":"ns","format":"ICEBERG"}`),
			s3tables.ExtendedKeyEntryType: []byte(s3tables.EntryTypeTable),
		}
		if marked {
			extended[filer_pb.ExtLockRequiredKey] = []byte("s3tables.table.across-filers." + name)
		}
		require.NoError(t, filer_pb.CreateEntry(ctx, clients[0], &filer_pb.CreateEntryRequest{
			Directory: dir,
			Entry: &filer_pb.Entry{
				Name:        name,
				IsDirectory: true,
				Attributes:  &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), FileMode: uint32(0755 | os.ModeDir)},
				Extended:    extended,
			},
		}))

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
				require.NoError(t, err, "%s write %d of %s", name, i, key)
			}
		}
		wg.Add(2)
		go write(clients[0], s3tables.ExtendedKeyPolicy)
		go write(clients[1], s3tables.ExtendedKeyMetadataVersion)
		wg.Wait()

		for via, client := range clients {
			require.Eventually(t, func() bool {
				resp, err := client.LookupDirectoryEntry(ctx, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
				return err == nil &&
					string(resp.Entry.Extended[s3tables.ExtendedKeyPolicy]) == strconv.Itoa(writes) &&
					string(resp.Entry.Extended[s3tables.ExtendedKeyMetadataVersion]) == strconv.Itoa(writes)
			}, 20*time.Second, 200*time.Millisecond, "%s: both writers' changes via filer %d", name, via)
		}
	}
}
