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
