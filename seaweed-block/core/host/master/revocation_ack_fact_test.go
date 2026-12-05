package master

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// QueryWorkspace names the server whose clean release was recorded (the ACK
// is accepted only from it, and kept as "<server>/<replica>"), so a client
// can tell its own host's release. A holder string not of that form names
// no server.
func TestRevocationAckFactNamesTheReleasingServer(t *testing.T) {
	id := RevocationAckFact("v1", &authority.WorkspaceRevokeAck{ReplicaID: "r1", Epoch: 3, HeadGen: 9, Holder: "node-a/r1"})
	got := id.GetIdentity()
	if got.GetVolumeId() != "v1" || got.GetReplicaId() != "r1" || got.GetEpoch() != 3 || got.GetServerId() != "node-a" || id.GetHeadGen() != 9 {
		t.Fatalf("ack fact %+v", id)
	}
	if s := RevocationAckFact("v1", &authority.WorkspaceRevokeAck{ReplicaID: "r1", Epoch: 3, Holder: "node-a/r2"}).GetIdentity().GetServerId(); s != "" {
		t.Fatalf("a holder of another replica named server %q", s)
	}
}
