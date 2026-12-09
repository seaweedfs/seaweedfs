package distributed_lock

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func (c *distributedLockCluster) filerClient(t *testing.T, index int) filer_pb.SeaweedFilerClient {
	t.Helper()
	conn, err := grpc.NewClient(c.filerGRPCAddress(index), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return filer_pb.NewSeaweedFilerClient(conn)
}

func fencedCreate(dir, name, lockName, token string) *filer_pb.CreateEntryRequest {
	return &filer_pb.CreateEntryRequest{
		Directory: dir,
		LockName:  lockName,
		LockToken: token,
		Fsync:     true,
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
			{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS},
		}},
		Entry: &filer_pb.Entry{
			Name:       name,
			Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), FileMode: 0644},
		},
	}
}

func TestFilerWriteGuaranteesAcrossFilers(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-filer integration test in short mode")
	}
	cluster := startDistributedLockCluster(t)
	t.Run("lock-checked create", func(t *testing.T) { testFencedCreateEntry(t, cluster) })
	t.Run("require_no_ttl", func(t *testing.T) { testRequireNoTtl(t, cluster) })
}

// A create naming a table lock, sent to either filer, is applied by the
// lock's primary while the token holds the lock and refused once it does not.
func testFencedCreateEntry(t *testing.T, cluster *distributedLockCluster) {
	clients := []filer_pb.SeaweedFilerClient{cluster.filerClient(t, 0), cluster.filerClient(t, 1)}
	owners := []pb.ServerAddress{cluster.filerServerAddress(0), cluster.filerServerAddress(1)}
	ring := lock_manager.NewHashRing(lock_manager.DefaultVnodeCount)
	ring.SetServers(owners)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	for primary := range owners {
		lockName := ""
		for i := 0; lockName == ""; i++ {
			if candidate := fmt.Sprintf("s3tables.table.fenced-%d.1", i); ring.GetPrimary(candidate) == owners[primary] {
				lockName = candidate
			}
		}
		other := 1 - primary
		dir := fmt.Sprintf("/fenced/primary-%d", primary)

		acquired, err := clients[other].DistributedLock(ctx, &filer_pb.LockRequest{Name: lockName, SecondsToLock: 30, Owner: "writer"})
		require.NoError(t, err)
		require.Empty(t, acquired.Error)
		renewed, err := clients[other].DistributedLock(ctx, &filer_pb.LockRequest{Name: lockName, SecondsToLock: 30, RenewToken: acquired.RenewToken, Owner: "writer"})
		require.NoError(t, err)
		require.Empty(t, renewed.Error)

		for i, token := range []string{renewed.RenewToken, acquired.RenewToken} {
			for via := range clients {
				name := fmt.Sprintf("held-%d-via-%d", i, via)
				resp, err := clients[via].CreateEntry(ctx, fencedCreate(dir, name, lockName, token))
				require.NoError(t, err)
				require.Equal(t, filer_pb.FilerError_OK, resp.ErrorCode, "%s: %s", name, resp.Error)
				found, err := clients[via].LookupDirectoryEntry(ctx, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
				require.NoError(t, err, name)
				require.NotNil(t, found.Entry, name)
			}
		}

		resp, err := clients[other].CreateEntry(ctx, fencedCreate(dir, "held-0-via-0", lockName, renewed.RenewToken))
		require.NoError(t, err)
		require.Equal(t, filer_pb.FilerError_PRECONDITION_FAILED, resp.ErrorCode)

		resp, err = clients[other].CreateEntry(ctx, fencedCreate(dir, "stale", lockName, "other-id/secret"))
		require.NoError(t, err)
		require.Equal(t, filer_pb.FilerError_LOCK_NOT_HELD, resp.ErrorCode, resp.Error)

		unlocked, err := clients[primary].DistributedUnlock(ctx, &filer_pb.UnlockRequest{Name: lockName, RenewToken: renewed.RenewToken})
		require.NoError(t, err)
		require.Empty(t, unlocked.Error)
		for via := range clients {
			resp, err = clients[via].CreateEntry(ctx, fencedCreate(dir, "released", lockName, renewed.RenewToken))
			require.NoError(t, err)
			require.Equal(t, filer_pb.FilerError_LOCK_NOT_HELD, resp.ErrorCode, resp.Error)
		}
		_, err = clients[primary].LookupDirectoryEntry(ctx, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: "released"})
		require.Error(t, err, "a refused create was stored")
	}
}

// require_no_ttl follows path rules as they change, on both filers.
func testRequireNoTtl(t *testing.T, cluster *distributedLockCluster) {
	clients := []filer_pb.SeaweedFilerClient{cluster.filerClient(t, 0), cluster.filerClient(t, 1)}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	setRules := func(conf string) {
		t.Helper()
		_, err := clients[0].CreateEntry(ctx, &filer_pb.CreateEntryRequest{
			Directory: "/etc/seaweedfs",
			Entry: &filer_pb.Entry{
				Name:       "filer.conf",
				Content:    []byte(conf),
				Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), FileMode: 0644, FileSize: uint64(len(conf))},
			},
		})
		require.NoError(t, err)
	}
	assignCode := func(via int) filer_pb.FilerError {
		resp, err := clients[via].AssignVolume(ctx, &filer_pb.AssignVolumeRequest{Count: 1, Path: "/wal/chunk", RequireNoTtl: true})
		require.NoError(t, err)
		if resp.ErrorCode == filer_pb.FilerError_OK {
			require.Empty(t, resp.Error)
			require.NotEmpty(t, resp.FileId)
		}
		return resp.ErrorCode
	}
	createCode := func(via int, name string) filer_pb.FilerError {
		resp, err := clients[via].CreateEntry(ctx, &filer_pb.CreateEntryRequest{
			Directory:    "/wal",
			RequireNoTtl: true,
			Entry:        &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), FileMode: 0644}},
		})
		require.NoError(t, err)
		return resp.ErrorCode
	}
	eventually := func(want filer_pb.FilerError) {
		t.Helper()
		for via := range clients {
			require.Eventually(t, func() bool { return assignCode(via) == want }, 20*time.Second, 200*time.Millisecond, "assign via filer %d", via)
			n := 0
			require.Eventually(t, func() bool {
				n++
				return createCode(via, fmt.Sprintf("entry-%d-%v-%d", via, want, n)) == want
			}, 20*time.Second, 200*time.Millisecond, "create via filer %d", via)
		}
	}

	eventually(filer_pb.FilerError_OK)
	setRules(`{"locations":[{"locationPrefix":"/wal/","ttl":"3m"}]}`)
	eventually(filer_pb.FilerError_TTL_NOT_ALLOWED)
	setRules(`{"locations":[]}`)
	eventually(filer_pb.FilerError_OK)
}
