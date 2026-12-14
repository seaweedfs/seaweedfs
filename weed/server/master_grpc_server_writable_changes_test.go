package weed_server

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

// A volume taken off the writable list without a heartbeat saying so reaches
// the clients in one push, and so does its return.
func TestMaintenanceModeTellsClientsTheVolumeIsUnwritable(t *testing.T) {
	topo := topology.NewTopology("test", nil, 32*1024, 5, false)
	dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "", "", map[string]uint32{"": 100})
	ms := newCollectionTestMaster(topo)
	client := make(chan *master_pb.KeepConnectedResponse, 16)
	ms.clientChans = map[string]chan *master_pb.KeepConnectedResponse{"filer@10.0.0.9:8888": client}
	ctx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	go ms.broadcastWritableChanges(ctx)

	awaitPush := func(what string) *master_pb.VolumeLocation {
		t.Helper()
		select {
		case resp := <-client:
			if resp.VolumeLocation == nil || resp.VolumeLocation.Url != dn.Url() {
				t.Fatalf("%s: pushed %+v, want a volume location of %s", what, resp, dn.Url())
			}
			return resp.VolumeLocation
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: nothing was pushed", what)
		}
		return nil
	}

	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{Id: 7, Collection: "c", Version: 3}}, dn)
	if got := awaitPush("registered"); !sameVids(got.WritableVids, 7) {
		t.Fatalf("registered: writable %v, want [7]", got.WritableVids)
	}

	topo.SetDataNodeMaintenanceMode(dn, true)
	if got := awaitPush("maintenance"); !sameVids(got.UnwritableVids, 7) || len(got.WritableVids) != 0 {
		t.Fatalf("maintenance: unwritable %v writable %v, want only 7 unwritable", got.UnwritableVids, got.WritableVids)
	}

	topo.SetDataNodeMaintenanceMode(dn, false)
	if got := awaitPush("maintenance over"); !sameVids(got.WritableVids, 7) || len(got.UnwritableVids) != 0 {
		t.Fatalf("maintenance over: unwritable %v writable %v, want only 7 writable", got.UnwritableVids, got.WritableVids)
	}
}

func TestShutdownStopsWritableChangesBroadcast(t *testing.T) {
	ms := newCollectionTestMaster(topology.NewTopology("test", nil, 32*1024, 5, false))
	ctx, stop := context.WithCancel(context.Background())
	ms.stopWritableChanges = stop
	done := make(chan struct{})
	go func() {
		ms.broadcastWritableChanges(ctx)
		close(done)
	}()
	ms.Shutdown()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the writable changes broadcast kept running after Shutdown")
	}
}
