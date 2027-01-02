package weed_server

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// The clock of A's host is behind, and A stamps its changes by the time of most. All
// that A delivered so far is past the time of its host.
func TestAwaitEventsOfAPeerWhoseHostClockIsBehind(t *testing.T) {
	c := newTwoFilers(t)
	setTimeOfMost(t, c.fsA.filer, time.Minute)
	ma := filer.NewMetaAggregator(c.fsB.filer, c.addrB, c.dial)
	c.fsB.filer.MetaAggregator = ma
	t.Cleanup(ma.Shutdown)
	ma.TrackPeerForTesting(c.addrA)
	await := func(peer pb.ServerAddress, limit time.Duration) error {
		ctx, cancel := context.WithTimeout(t.Context(), limit)
		defer cancel()
		return c.fsB.awaitEventsOf(ctx, []pb.ServerAddress{peer})
	}

	// The filers ping each other to set that time, which must not wait for it.
	pinged, err := c.fsA.Ping(t.Context(), &filer_pb.PingRequest{})
	require.NoError(t, err)
	require.Zero(t, pinged.LogTsNs)

	ma.ReportPeerWatermarksForTesting(c.addrA, c.fsA.filer.LogFenceTsNs(), 0)
	_, err = c.fsA.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: "/", Entry: &filer_pb.Entry{Name: "last", Attributes: raceFileAttributes()}})
	require.NoError(t, err)
	require.Error(t, await(c.addrA, 200*time.Millisecond), "the last change of A has not arrived")

	time.AfterFunc(100*time.Millisecond, func() {
		ma.ReportPeerWatermarksForTesting(c.addrA, c.fsA.filer.Now().UnixNano(), 0)
	})
	require.NoError(t, await(c.addrA, 5*time.Second))
}

type olderFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	now int64
}

func (f *olderFiler) Ping(context.Context, *filer_pb.PingRequest) (*filer_pb.PingResponse, error) {
	return &filer_pb.PingResponse{StartTimeNs: f.now}, nil
}

func TestAwaitEventsOfAPeerThatTellsOnlyItsHostsTime(t *testing.T) {
	c := newTwoFilers(t)
	now := time.Now().UnixNano()
	port := serveGrpc(t, func(s *grpc.Server) { filer_pb.RegisterSeaweedFilerServer(s, &olderFiler{now: now}) })
	older := pb.NewServerAddressWithGrpcPort("127.0.0.1:1", port)
	ma := filer.NewMetaAggregator(c.fsB.filer, c.addrB, c.dial)
	c.fsB.filer.MetaAggregator = ma
	t.Cleanup(ma.Shutdown)
	ma.TrackPeerForTesting(older)

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	ma.ReportPeerWatermarksForTesting(older, now-1, 0)
	require.Error(t, c.fsB.awaitEventsOf(ctx, []pb.ServerAddress{older}))
	ma.ReportPeerWatermarksForTesting(older, now, 0)
	require.NoError(t, c.fsB.awaitEventsOf(t.Context(), []pb.ServerAddress{older}))
}
