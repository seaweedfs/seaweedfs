package shell

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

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
		}}}, {Id: "down"}},
	}}}}, nil
}

// commandEnvWithFiler has that master and an empty filer.
func commandEnvWithFiler(t *testing.T) *CommandEnv {
	master := &oneCollectionMaster{}
	master.leader = startFakeDiscoveryMaster(t, master)
	commandEnv, cancel := discoveryEnv(master.leader, 3*time.Second)
	t.Cleanup(cancel)
	master.filer = newFsDuTestCommandEnv(t, &stubFilerServer{}).FilerAddress()
	commandEnv.option.FilerAddress = master.filer
	return commandEnv
}

func TestVolumeFsckNamesACollectionWithoutVolumes(t *testing.T) {
	commandEnv := commandEnvWithFiler(t)
	commandEnv.SetNoLock(true)

	for collection, named := range map[string]string{
		"typo":       "typo",
		"live,typo":  "typo",
		"no-match-*": "",
		"_default":   "",
	} {
		t.Run(collection, func(t *testing.T) {
			var out bytes.Buffer
			err := (&commandVolumeFsck{}).Do([]string{"-collection=" + collection}, commandEnv, &out)
			if collection == "live,typo" {
				// the run goes on to the live volume, which this master cannot serve
				require.ErrorContains(t, err, "volume 1 on a:8080")
			} else {
				require.NoError(t, err)
			}
			if named == "" {
				assert.NotContains(t, out.String(), "no volume belongs to")
				return
			}
			assert.Contains(t, out.String(), `no volume belongs to collection "`+named+`"`)
		})
	}
}

func TestVolumeBalanceUnknownNames(t *testing.T) {
	for _, tt := range []struct {
		args    []string
		wantOut string
		wantErr string
	}{
		{args: []string{"-collection=typo"}, wantOut: `no volume belongs to collection "typo"`},
		{args: []string{"-dataCenter=typo"}, wantErr: `data center "typo" not found`},
		{args: []string{"-racks=r,typo"}, wantErr: `rack "typo" not found`},
		{args: []string{"-nodes=typo:8080"}, wantErr: `node "typo:8080" not found`},
		{args: []string{"-collection=live", "-dataCenter=dc", "-racks=r", "-nodes=a:8080"}},
		{args: []string{"-collection=live", "-racks=r,down"}},
	} {
		t.Run(strings.Join(tt.args, " "), func(t *testing.T) {
			// each run waits a few seconds for the topology
			t.Parallel()
			var out bytes.Buffer
			err := (&commandVolumeBalance{}).Do(append(tt.args, "-noLock"), commandEnvWithFiler(t), &out)
			if tt.wantErr != "" {
				assert.EqualError(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			if tt.wantOut == "" {
				assert.NotContains(t, out.String(), "no volume belongs to")
				return
			}
			assert.Contains(t, out.String(), tt.wantOut)
		})
	}
}
