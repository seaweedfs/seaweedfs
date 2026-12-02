package weed_server

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
)

// A token looked up for a file id must pass the volume server's check for
// that file, as the one /dir/lookup hands out does.
func TestLookupVolumeTokenAuthorizesTheFileId(t *testing.T) {
	ms := newLeaderMaster()
	ms.guard = security.NewGuard(nil, "write-key", 10, "", 0, "", "")
	node := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "node1", map[string]uint32{"": 10})
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{Id: 7, Size: 100}}, node)

	resp, err := ms.LookupVolume(context.Background(), &master_pb.LookupVolumeRequest{VolumeOrFileIds: []string{"7,01637037d6"}})
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(resp.VolumeIdLocations) != 1 || resp.VolumeIdLocations[0].Auth == "" {
		t.Fatalf("answer = %+v, want one location with a token", resp.VolumeIdLocations)
	}

	r := httptest.NewRequest("DELETE", "/7,01637037d6", nil)
	r.Header.Set("Authorization", security.BearerPrefix+resp.VolumeIdLocations[0].Auth)
	vs := &VolumeServer{}
	if !vs.checkJwtAuthorizationWithKey(r, "7", "01637037d6", security.SigningKey("write-key"), nil) {
		t.Fatal("the volume server refuses the token looked up for its file")
	}
}
