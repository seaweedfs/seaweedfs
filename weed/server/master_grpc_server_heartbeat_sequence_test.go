package weed_server

import (
	"io"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A volume server reports the largest needle id it holds. The ids handed out
// to uploads that had not landed when the previous master was lost are above
// it, so a master that has just met the server must not count on from there:
// it would hand those ids out a second time.
func TestSendHeartbeatStartsFileIdsPastTheUnwrittenOnes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		reports    []uint64
		wantNextId uint64
	}{
		{name: "the first report of a server", reports: []uint64{1000},
			wantNextId: 1000 + unwrittenFileIdMargin + 1},
		// under one master every id handed out is known to it already
		{name: "its later reports", reports: []uint64{1000, 1000 + unwrittenFileIdMargin + 500},
			wantNextId: 1000 + unwrittenFileIdMargin + 500 + 1},
		{name: "a server that holds nothing", reports: []uint64{0}, wantNextId: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ms := newLeaderMaster()
			ms.Topo.RaftServer = admitTestRaftServer{}

			stream := &fakeHeartbeatStream{}
			for _, maxFileKey := range tc.reports {
				stream.heartbeats = append(stream.heartbeats, &master_pb.Heartbeat{Ip: "10.0.0.2", Port: 8080, MaxFileKey: maxFileKey})
			}
			require.ErrorIs(t, ms.SendHeartbeat(stream), io.EOF)

			assert.Equal(t, tc.wantNextId, ms.Topo.Sequence.NextFileId(1))
		})
	}
}
