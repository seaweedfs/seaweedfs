package dash

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// Without a master, the filers known from before serve on, after one wait.
func TestFilersWithoutAMaster(t *testing.T) {
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	masterClient := wdclient.NewMasterClient(dialOption, "", "admin", "", "", "", *pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{}))
	synctest.Test(t, func(t *testing.T) {
		s := &AdminServer{
			masterClient:         masterClient,
			filerCacheExpiration: 30 * time.Second,
			cachedFilers:         []string{"filer"},
			filerGroups:          []*plugin_pb.FilerGroupNodes{{FilerGroup: "g1"}},
		}
		start := time.Now()
		require.True(t, s.HasFilerGroup("g1"))
		require.Equal(t, masterWait, time.Since(start))
		require.True(t, s.HasFilerGroup("g1"))
		require.Equal(t, masterWait, time.Since(start), "the next request does not wait again")

		start = time.Now()
		require.Equal(t, "filer", s.GetFilerAddress())
		require.Equal(t, "filer", s.GetFilerAddress())
		require.Equal(t, masterWait, time.Since(start))

		time.Sleep(masterRetryDelay + time.Second)
		start = time.Now()
		require.Equal(t, "filer", s.GetFilerAddress())
		require.Equal(t, masterWait, time.Since(start), "it asks for a master again")

		s.InvalidateCache()
		start = time.Now()
		require.Empty(t, s.GetFilerAddress())
		require.Empty(t, s.GetFilerAddress())
		require.Equal(t, masterWait, time.Since(start), "nor does it wait again with no filer known")
	})
}

func TestKeepFilerGroup(t *testing.T) {
	all := func() *plugin_pb.ClusterContext {
		return &plugin_pb.ClusterContext{FilerAddresses: []string{"f0"}, FilerGroups: []*plugin_pb.FilerGroupNodes{
			{FilerAddresses: []string{"f0"}, S3GrpcAddresses: []string{"s0"}},
			{FilerGroup: "g1", FilerAddresses: []string{"f1"}, S3GrpcAddresses: []string{"s1"}},
		}}
	}
	clusterContext := all()
	require.NoError(t, keepFilerGroup(clusterContext, "g1"))
	require.Equal(t, "g1", clusterContext.FilerGroup)
	require.Len(t, clusterContext.FilerGroups, 1)
	require.Equal(t, []string{"f1"}, clusterContext.FilerAddresses)
	require.Equal(t, []string{"s1"}, clusterContext.S3GrpcAddresses)
	require.Error(t, keepFilerGroup(all(), "gone"))

	// an admin server started for g1
	require.NoError(t, keepFilerGroup(&plugin_pb.ClusterContext{FilerGroup: "g1"}, "g1"))
	require.Error(t, keepFilerGroup(&plugin_pb.ClusterContext{FilerGroup: "g1"}, "g2"))
}
