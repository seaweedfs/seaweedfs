package s3api

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/seaweedfs/raft"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// TestCollectionInfoLogicalSize verifies logical size excludes un-vacuumed
// garbage and never goes negative. Quota enforcement runs on this value so a
// bucket full of tombstones is not flipped read-only while its live data is
// under quota.
func TestCollectionInfoLogicalSize(t *testing.T) {
	cases := []struct {
		name     string
		size     float64
		deleted  float64
		expected float64
	}{
		{"no garbage", 1000, 0, 1000},
		{"some garbage", 1000, 300, 700},
		{"all garbage", 1000, 1000, 0},
		{"deleted exceeds size clamps to zero", 300, 1000, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			info := &CollectionInfo{Size: tc.size, DeletedByteCount: tc.deleted}
			if got := info.LogicalSize(); got != tc.expected {
				t.Errorf("LogicalSize(): got %.0f, want %.0f", got, tc.expected)
			}
		})
	}
}

func TestBucketSizeMetricsTickWithoutLockDropsGauges(t *testing.T) {
	gauges := map[string]*prometheus.GaugeVec{
		"bucket_size_bytes":          stats.S3BucketSizeBytesGauge,
		"bucket_physical_size_bytes": stats.S3BucketPhysicalSizeBytesGauge,
		"bucket_object_count":        stats.S3BucketObjectCountGauge,
		"bucket_quota_bytes":         stats.S3BucketQuotaBytesGauge,
		"bucket_read_only":           stats.S3BucketReadOnlyGauge,
	}
	t.Cleanup(stats.ResetBucketSizeMetrics)
	for _, bucket := range []string{"tick-a", "tick-b"} {
		stats.UpdateBucketSizeMetrics(bucket, 100, 200, 3)
		stats.UpdateBucketQuotaMetrics(bucket, 1000, true)
	}
	// No masters configured: the collection gives up before it touches a gauge.
	s3a := &S3ApiServer{option: &S3ApiServerOption{}}

	s3a.bucketSizeMetricsTick(context.Background(), true)
	for name, g := range gauges {
		if n := testutil.CollectAndCount(g); n != 2 {
			t.Fatalf("after a tick with the lock, %s has %d series, want 2", name, n)
		}
	}

	s3a.bucketSizeMetricsTick(context.Background(), false)
	for name, g := range gauges {
		if n := testutil.CollectAndCount(g); n != 0 {
			t.Errorf("after a tick without the lock, %s has %d series, want 0", name, n)
		}
	}
}

// What somebody else changes while the quotas are enforced must hold: a path rule
// they save stays in filer.conf, a bucket whose quota they remove, too early
// to find the read-only flag, does not stay read-only, and one they lock
// themselves after removing its quota stays locked.
func TestEnforceBucketQuotasKeepsChangesMadeMeanwhile(t *testing.T) {
	t.Cleanup(stats.ResetBucketSizeMetrics)
	const confKey, bucketKey = filer.DirectoryEtcSeaweedFS + "/" + filer.FilerConfName, "/buckets/full"
	for _, tc := range []struct {
		name                       string
		removeQuota, lockMeanwhile bool
		wantReadOnly               bool
	}{
		{name: "quota kept", wantReadOnly: true},
		{name: "quota removed", removeQuota: true},
		{name: "quota removed and bucket locked", removeQuota: true, lockMeanwhile: true, wantReadOnly: true},
	} {
		f := &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{bucketKey: {Name: "full", IsDirectory: true, Quota: 1000}}}
		conf := func() *filer.FilerConf {
			fc := filer.NewFilerConf()
			require.NoError(t, fc.LoadFromBytes(f.entries[confKey].Content))
			return fc
		}
		save := func(fc *filer.FilerConf) {
			var buf bytes.Buffer
			require.NoError(t, fc.ToText(&buf))
			f.entries[confKey] = &filer_pb.Entry{
				Name: filer.FilerConfName, Content: buf.Bytes(),
				Attributes: &filer_pb.FuseAttributes{Md5: util.Md5(buf.Bytes())},
			}
		}
		save(filer.NewFilerConf())
		f.beforeUpdate = func() {
			f.beforeUpdate = nil
			fc := conf()
			require.NoError(t, fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/meanwhile/", Ttl: "1d"}))
			if tc.lockMeanwhile {
				require.NoError(t, fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/full/", ReadOnly: true}))
			}
			save(fc)
			if tc.removeQuota {
				f.entries[bucketKey].Quota = 0
			}
		}

		s3a := newHeadBucketTestServer(t, f)
		s3a.enforceBucketQuotas(context.Background(), []*filer_pb.Entry{{Name: "full", Quota: 1000}}, map[string]*CollectionInfo{"full": {Size: 2000}})

		require.Equal(t, tc.wantReadOnly, conf().MatchStorageRule("/buckets/full/").ReadOnly, tc.name)
		wantGauge := 0.0
		if tc.wantReadOnly {
			wantGauge = 1
		}
		require.Equal(t, wantGauge, testutil.ToFloat64(stats.S3BucketReadOnlyGauge.WithLabelValues("full")), tc.name)
		require.Equal(t, "1d", conf().MatchStorageRule("/meanwhile/").Ttl)
	}
}

// raftTestMaster is a master that either leads or follows. Like a real one, a
// follower sends a KeepConnected client on to the leader and refuses the
// queries only the leader can answer.
type raftTestMaster struct {
	master_pb.UnimplementedSeaweedServer
	leader   pb.ServerAddress
	isLeader bool
}

func (m *raftTestMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{
		VolumeLocation: &master_pb.VolumeLocation{Leader: string(m.leader)},
	}); err != nil {
		return err
	}
	if !m.isLeader {
		return nil
	}
	<-stream.Context().Done()
	return nil
}

func (m *raftTestMaster) CollectionStatistics(ctx context.Context, req *master_pb.CollectionStatisticsRequest) (*master_pb.CollectionStatisticsResponse, error) {
	if !m.isLeader {
		return nil, raft.NotLeaderError
	}
	return &master_pb.CollectionStatisticsResponse{
		Collections: []*master_pb.CollectionStatistics{
			{Collection: "leader-says", FileCount: 7, Size: 1000, DeletedByteCount: 100, PhysicalSize: 2000, VolumeCount: 1},
		},
	}, nil
}

func (m *raftTestMaster) VolumeList(ctx context.Context, req *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	if !m.isLeader {
		return nil, raft.NotLeaderError
	}
	return &master_pb.VolumeListResponse{
		VolumeSizeLimitMb: 1,
		TopologyInfo: &master_pb.TopologyInfo{
			DataCenterInfos: []*master_pb.DataCenterInfo{{
				RackInfos: []*master_pb.RackInfo{{
					DataNodeInfos: []*master_pb.DataNodeInfo{{
						DiskInfos: map[string]*master_pb.DiskInfo{"": {
							VolumeInfos: []*master_pb.VolumeInformationMessage{
								{Id: 1, Collection: req.Collection, Size: 300},
							},
						}},
					}},
				}},
			}},
		},
	}, nil
}

// testMasterAddress gives each fake master its own port in both halves of the
// address: masters are told apart by the HTTP half, so a shared one would make
// the follower's redirect point back at itself.
func testMasterAddress(lis net.Listener) pb.ServerAddress {
	_, port, _ := net.SplitHostPort(lis.Addr().String())
	return pb.ServerAddress(fmt.Sprintf("127.0.0.1:%s.%s", port, port))
}

func listenForTestMaster(t *testing.T) net.Listener {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return lis
}

func serveTestMaster(t *testing.T, lis net.Listener, master master_pb.SeaweedServer) {
	t.Helper()
	grpcServer := grpc.NewServer()
	master_pb.RegisterSeaweedServer(grpcServer, master)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)
	pb.InvalidateGrpcConnection(lis.Addr().String())
}

// newS3ApiServerAfterTheMastersMoved builds an S3 server the way one looks
// after its masters were replaced: the master list it started with holds a
// follower and a master that is gone, and the leader is a master it was never
// told about. Its master client starts from that same list, as it does in
// NewS3ApiServer.
func newS3ApiServerAfterTheMastersMoved(t *testing.T) *S3ApiServer {
	t.Helper()
	leaderLis, followerLis, goneLis := listenForTestMaster(t), listenForTestMaster(t), listenForTestMaster(t)
	leader, follower, gone := testMasterAddress(leaderLis), testMasterAddress(followerLis), testMasterAddress(goneLis)
	goneLis.Close()
	serveTestMaster(t, leaderLis, &raftTestMaster{leader: leader, isLeader: true})
	serveTestMaster(t, followerLis, &raftTestMaster{leader: leader})

	dial := grpc.WithTransportCredentials(insecure.NewCredentials())
	masters := []pb.ServerAddress{follower, gone}
	masterMap := make(map[string]pb.ServerAddress)
	for i, addr := range masters {
		masterMap[fmt.Sprintf("master%d", i)] = addr
	}
	mc := wdclient.NewMasterClient(dial, "", cluster.S3Type, pb.ServerAddress("localhost:0"), "", "", *pb.NewServiceDiscoveryFromMap(masterMap))
	connecting, stopConnecting := context.WithCancel(context.Background())
	t.Cleanup(stopConnecting)
	go mc.KeepConnectedToMaster(connecting)

	// Wait for the client to settle on the leader. Until then it can still be
	// on the follower it reached first, and the follower refuses the query.
	deadline := time.Now().Add(20 * time.Second)
	for {
		waiting, cancel := context.WithTimeout(context.Background(), time.Second)
		current := mc.GetMaster(waiting)
		cancel()
		if current.Equals(leader) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the master client never reached the leader %s (current %q)", leader, current)
		}
		time.Sleep(20 * time.Millisecond)
	}

	return &S3ApiServer{
		option:       &S3ApiServerOption{Masters: masters, Filers: []pb.ServerAddress{gone}, GrpcDialOption: dial, BucketsPath: "/buckets"},
		masterClient: mc,
	}
}

// TestCollectCollectionInfoAsksTheLeaderAfterTheMastersMoved: once the leader
// is a master the S3 server was not started with, the bucket sizes still come
// from it. Asking the startup list instead reaches only the follower, which
// refuses, and the gone master, so every round fails, the bucket size gauges
// expire and quota enforcement stops, all without a word at the default log
// level.
func TestCollectCollectionInfoAsksTheLeaderAfterTheMastersMoved(t *testing.T) {
	s3a := newS3ApiServerAfterTheMastersMoved(t)

	infos, err := s3a.collectCollectionInfoFromMaster(context.Background())
	if err != nil {
		t.Fatalf("collect collection info: %v", err)
	}
	info, found := infos["leader-says"]
	if !found {
		t.Fatalf("collection info %v does not hold the leader's collection", infos)
	}
	if info.LogicalSize() != 900 || info.PhysicalSize != 2000 || info.FileCount != 7 {
		t.Errorf("collection info %+v, want the leader's numbers", *info)
	}
}

type lockNamesFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	names chan string
}

func (f *lockNamesFiler) DistributedLock(ctx context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	select {
	case f.names <- req.Name:
	default:
	}
	return &filer_pb.LockResponse{RenewToken: "token", LockOwner: req.Owner, Generation: 1}, nil
}

func (f *lockNamesFiler) DistributedUnlock(ctx context.Context, req *filer_pb.UnlockRequest) (*filer_pb.UnlockResponse, error) {
	return &filer_pb.UnlockResponse{}, nil
}

// The first filer of -filer is away and the masters list another: the lock that
// allows a gateway to enforce the quotas is asked of that one.
func TestBucketSizeMetricsLockWithoutTheFirstFiler(t *testing.T) {
	delay := bucketSizeMetricsDelay
	bucketSizeMetricsDelay = 0

	goneLis, liveLis := listenForTestMaster(t), listenForTestMaster(t)
	gone, live := testMasterAddress(goneLis), testMasterAddress(liveLis)
	goneLis.Close()
	filerServer := &lockNamesFiler{names: make(chan string, 1)}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, filerServer)
	go func() { _ = grpcServer.Serve(liveLis) }()
	t.Cleanup(grpcServer.Stop)

	option := &S3ApiServerOption{
		Filers:         []pb.ServerAddress{gone, live},
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	s3a := &S3ApiServer{option: option, masterClient: &wdclient.MasterClient{}, objectWriteLockClient: newObjectWriteLockClient(option)}
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{live}, 1)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s3a.startBucketSizeMetricsLoop(ctx)
	}()
	defer func() {
		cancel()
		<-done
		bucketSizeMetricsDelay = delay
	}()
	select {
	case name := <-filerServer.names:
		if name != s3MetricsLockName {
			t.Errorf("got lock %q, want %q", name, s3MetricsLockName)
		}
	case <-time.After(10 * time.Second):
		t.Error("the filer that runs was not asked for the lock")
	}
}
