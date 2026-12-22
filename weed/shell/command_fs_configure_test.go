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

type volumeListTestMaster struct {
	fakeDiscoveryServer
	volumes []*master_pb.VolumeInformationMessage
}

func (m *volumeListTestMaster) VolumeList(context.Context, *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	disk := &master_pb.DiskInfo{VolumeInfos: m.volumes}
	node := &master_pb.DataNodeInfo{Id: "vs", DiskInfos: map[string]*master_pb.DiskInfo{"": disk}}
	rack := &master_pb.RackInfo{Id: "r", DataNodeInfos: []*master_pb.DataNodeInfo{node}}
	return &master_pb.VolumeListResponse{TopologyInfo: &master_pb.TopologyInfo{
		DataCenterInfos: []*master_pb.DataCenterInfo{{Id: "dc", RackInfos: []*master_pb.RackInfo{rack}}},
	}}, nil
}

// Somebody else saves a rule between the read and the save of filer.conf: every
// command that changes a rule must keep it.
func TestFilerConfCommandsKeepRuleSavedMeanwhile(t *testing.T) {
	master := &volumeListTestMaster{volumes: []*master_pb.VolumeInformationMessage{{Id: 1, Collection: "taken", Size: 2000}}}
	master.leader = startFakeDiscoveryMaster(t, master)
	masterEnv, cancel := discoveryEnv(master.leader, 10*time.Second)
	defer cancel()

	for _, tc := range []struct {
		command command
		args    []string
		want    string
	}{
		{&commandFsConfigure{}, []string{"-locationPrefix=/mine/", "-ttl=1d", "-apply"}, "/meanwhile/ /mine/ /old/"},
		{&commandFsConfigure{}, []string{"-locationPrefix=/old/", "-delete", "-apply"}, "/meanwhile/"},
		{&commandS3BucketQuotaEnforce{}, []string{"-apply"}, "/buckets/taken/ /meanwhile/ /old/"},
		{&commandS3BucketAdopt{}, []string{"-dir=/mydata", "-collection=mycol", "-apply"}, "/buckets/mydata/ /meanwhile/ /old/"},
	} {
		t.Run(tc.command.Name()+" "+tc.args[0], func(t *testing.T) {
			s := newBucketAdoptTestFilerServer(t, &filer_pb.FilerConf_PathConf{LocationPrefix: "/old/", Ttl: "7d"})
			s.put("/buckets", &filer_pb.Entry{Name: "taken", IsDirectory: true, Quota: 1000})
			s.beforeSave = func() { s.saveAnotherRule(t) }
			commandEnv, cleanup := newFsTestCommandEnv(t, s)
			defer cleanup()
			commandEnv.MasterClient = masterEnv.MasterClient
			commandEnv.option.FilerGroup = new(string)

			require.NoError(t, tc.command.Do(tc.args, commandEnv, io.Discard))
			assert.Equal(t, tc.want, s.ruleText())
		})
	}
}

// The quota is removed while it is enforced, too early to find the read-only flag:
// the bucket must not stay read-only.
func TestS3BucketQuotaEnforceUnlocksBucketWithoutQuota(t *testing.T) {
	master := &volumeListTestMaster{volumes: []*master_pb.VolumeInformationMessage{{Id: 1, Collection: "taken", Size: 2000}}}
	master.leader = startFakeDiscoveryMaster(t, master)
	masterEnv, cancel := discoveryEnv(master.leader, 10*time.Second)
	defer cancel()
	s := newBucketAdoptTestFilerServer(t, &filer_pb.FilerConf_PathConf{LocationPrefix: "/old/", Ttl: "7d"})
	s.put("/buckets", &filer_pb.Entry{Name: "taken", IsDirectory: true, Quota: 1000})
	s.beforeSave = func() { s.put("/buckets", &filer_pb.Entry{Name: "taken", IsDirectory: true}) }
	commandEnv, cleanup := newFsTestCommandEnv(t, s)
	defer cleanup()
	commandEnv.MasterClient = masterEnv.MasterClient
	commandEnv.option.FilerGroup = new(string)

	var out strings.Builder
	require.NoError(t, (&commandS3BucketQuotaEnforce{}).Do([]string{"-apply"}, commandEnv, &out))
	assert.False(t, s.savedConf().MatchStorageRule("/buckets/taken/").ReadOnly)
	assert.Contains(t, out.String(), "bucket taken is writable again")
}
