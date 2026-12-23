package filer

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

// emptyClusterMaster is a leader that tracks no filers.
type emptyClusterMaster struct {
	collectionDeleteMaster
	leader    atomic.Value
	listCalls atomic.Int32
}

func (m *emptyClusterMaster) GetMasterConfiguration(context.Context, *master_pb.GetMasterConfigurationRequest) (*master_pb.GetMasterConfigurationResponse, error) {
	leader, _ := m.leader.Load().(string)
	return &master_pb.GetMasterConfigurationResponse{Leader: leader}, nil
}

func (m *emptyClusterMaster) ListClusterNodes(context.Context, *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	m.listCalls.Add(1)
	return &master_pb.ListClusterNodesResponse{}, nil
}

func TestListExistingPeerUpdatesTakesTheFirstEmptyAnswerOfTheOnlyMember(t *testing.T) {
	master := &emptyClusterMaster{}
	f, _ := newFilerWithMaster(t, master)
	f.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	master.leader.Store(string(f.MasterClient.ListMasters()[0]))
	f.SkipEmptyMembershipConfirm = true

	start := time.Now()
	nodes, err := f.ListExistingPeerUpdates(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 0 {
		t.Fatalf("peers %v from a master that tracks none", nodes)
	}
	if took := time.Since(start); took >= leaderSettleInterval {
		t.Fatalf("listing the peers of the only member took %v, re-polling the leader", took)
	}
	if calls := master.listCalls.Load(); calls != 2 {
		t.Fatalf("%d peer listings, want one from the leader and one from the master scan", calls)
	}
}
