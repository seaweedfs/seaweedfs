package shell

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// oneCollectionMaster has one server, a:8080 in rack r of data center dc, and
// one collection, live, with a volume on it.
type oneCollectionMaster struct {
	fakeDiscoveryServer
}

func (s *oneCollectionMaster) CollectionList(context.Context, *master_pb.CollectionListRequest) (*master_pb.CollectionListResponse, error) {
	return &master_pb.CollectionListResponse{Collections: []*master_pb.Collection{{Name: "live"}}}, nil
}

func (s *oneCollectionMaster) VolumeList(context.Context, *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	return &master_pb.VolumeListResponse{VolumeSizeLimitMb: 1024, TopologyInfo: &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc", RackInfos: []*master_pb.RackInfo{{Id: "r", DataNodeInfos: []*master_pb.DataNodeInfo{{
			Id:        "a:8080",
			DiskInfos: map[string]*master_pb.DiskInfo{"": {MaxVolumeCount: 8, VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: 1, Collection: "live"}}}},
		}}}},
	}}}}, nil
}

// commandEnvWithBucket has that master, and a filer with the bucket "new-bucket".
func commandEnvWithBucket(t *testing.T) *CommandEnv {
	master := &oneCollectionMaster{}
	master.leader = startFakeDiscoveryMaster(t, master)
	commandEnv, cancel := discoveryEnv(master.leader, 3*time.Second)
	t.Cleanup(cancel)
	commandEnv.option.FilerAddress = newFsDuTestCommandEnv(t, &stubFilerServer{entries: map[string]*filer_pb.Entry{
		"/buckets/new-bucket": {Name: "new-bucket", IsDirectory: true},
	}}).FilerAddress()
	return commandEnv
}

func TestVolumeFsckUnknownCollection(t *testing.T) {
	commandEnv := commandEnvWithBucket(t)
	commandEnv.SetNoLock(true)

	for collection, unknown := range map[string]string{
		"typo":       "typo",
		"live,typo":  "typo",
		"new-bucket": "",
		"no-match-*": "",
		"_default":   "",
	} {
		t.Run(collection, func(t *testing.T) {
			err := (&commandVolumeFsck{}).Do([]string{"-collection=" + collection}, commandEnv, io.Discard)
			if unknown == "" {
				require.NoError(t, err)
				return
			}
			assert.EqualError(t, err, `collection "`+unknown+`" not found`)
		})
	}
}

func TestVolumeBalanceUnknownNames(t *testing.T) {
	for _, tt := range []struct {
		args    []string
		wantErr string
	}{
		{[]string{"-collection=typo"}, `collection "typo" not found`},
		{[]string{"-dataCenter=typo"}, `data center "typo" not found`},
		{[]string{"-racks=r,typo"}, `rack "typo" not found`},
		{[]string{"-nodes=typo:8080"}, `node "typo:8080" not found`},
		{[]string{"-collection=new-bucket"}, ""},
		{[]string{"-collection=live", "-dataCenter=dc", "-racks=r", "-nodes=a:8080"}, ""},
	} {
		t.Run(strings.Join(tt.args, " "), func(t *testing.T) {
			// each run waits a few seconds for the topology
			t.Parallel()
			err := (&commandVolumeBalance{}).Do(append(tt.args, "-noLock"), commandEnvWithBucket(t), io.Discard)
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			assert.EqualError(t, err, tt.wantErr)
		})
	}
}
