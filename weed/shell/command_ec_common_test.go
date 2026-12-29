package shell

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/stretchr/testify/assert"
)

// The ec and tier commands read an empty -collection as the collection with no
// name, unlike -collectionPattern, where empty means every collection.
func TestCompileCollectionPattern(t *testing.T) {
	tests := []struct {
		pattern string
		matches []string
		misses  []string
	}{
		{pattern: "", matches: []string{""}, misses: []string{"pictures"}},
		{pattern: CollectionDefault, matches: []string{""}, misses: []string{"pictures"}},
		{pattern: "pictures", matches: []string{"pictures"}, misses: []string{"", "pictures-backup"}},
		{pattern: "pictures,videos", matches: []string{"pictures", "videos"}, misses: []string{"", "clips"}},
		{pattern: "pictures," + CollectionDefault, matches: []string{"pictures", ""}, misses: []string{"clips"}},
		{pattern: "pictures*", matches: []string{"pictures", "pictures-backup"}, misses: []string{"clips"}},
		{pattern: "^pictures", matches: []string{"pictures", "pictures-backup"}, misses: []string{"clips"}},
		{pattern: "*", matches: []string{"", "pictures"}},
	}

	for _, tt := range tests {
		matcher, err := compileCollectionPattern(tt.pattern)
		if err != nil {
			t.Fatalf("compileCollectionPattern(%q): %v", tt.pattern, err)
		}
		for _, collection := range tt.matches {
			if !matcher.Matches(collection) {
				t.Errorf("pattern %q should match collection %q", tt.pattern, collection)
			}
		}
		for _, collection := range tt.misses {
			if matcher.Matches(collection) {
				t.Errorf("pattern %q should not match collection %q", tt.pattern, collection)
			}
		}
	}
}

// sevenServerMaster has volume 1 on the first of seven volume servers.
type sevenServerMaster struct {
	fakeDiscoveryServer
	defaultReplication string
}

func (s *sevenServerMaster) GetMasterConfiguration(context.Context, *master_pb.GetMasterConfigurationRequest) (*master_pb.GetMasterConfigurationResponse, error) {
	return &master_pb.GetMasterConfigurationResponse{DefaultReplication: s.defaultReplication}, nil
}

func (s *sevenServerMaster) VolumeList(context.Context, *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	rack := &master_pb.RackInfo{Id: "r"}
	for i := range 7 {
		rack.DataNodeInfos = append(rack.DataNodeInfos, &master_pb.DataNodeInfo{
			Id:        fmt.Sprintf("n%d:8080", i),
			DiskInfos: map[string]*master_pb.DiskInfo{"": {MaxVolumeCount: 10}},
		})
	}
	rack.DataNodeInfos[0].DiskInfos[""].VolumeInfos = []*master_pb.VolumeInformationMessage{{Id: 1}}
	return &master_pb.VolumeListResponse{TopologyInfo: &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc", RackInfos: []*master_pb.RackInfo{rack},
	}}}}, nil
}

func TestEcEncodeEasesADefaultPlacementTheClusterCannotMeet(t *testing.T) {
	for _, tc := range []struct {
		name               string
		defaultReplication string
		args               []string
		eased              bool
	}{
		{"default 001", "001", nil, true},
		{"default 000", "000", nil, false},
		{"001 given", "001", []string{"-shardReplicaPlacement=001"}, false},
		{"without a rebalance", "001", []string{"-rebalance=false"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			master := &sevenServerMaster{defaultReplication: tc.defaultReplication}
			addr := startFakeDiscoveryMaster(t, master)
			master.leader = addr
			commandEnv, cancel := discoveryEnv(addr, 10*time.Second)
			defer cancel()
			commandEnv.noLock = true

			var out bytes.Buffer
			err := (&commandEcEncode{}).Do(append([]string{"-volumeId=1"}, tc.args...), commandEnv, &out)
			// the fake master lists no location, so the encode stops there
			assert.ErrorContains(t, err, "volume 1 not found")
			if tc.eased {
				assert.Contains(t, out.String(), "master default replication 001: using 004")
			} else {
				assert.NotContains(t, out.String(), "master default replication")
			}
		})
	}
}
