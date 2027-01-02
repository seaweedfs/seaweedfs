package shell

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

func TestCompareBucketNames(t *testing.T) {
	names := []*master_pb.BucketName{{Bucket: "photos", FilerGroup: "east"}, {Bucket: "gone", FilerGroup: "east"}, {Bucket: "stopped", FilerGroup: "south"}, {Bucket: "music", FilerGroup: "south"}}
	require.Equal(t, []string{
		`bucket docs of filer group "" has no name yet: its filers claim it within a minute, once all masters and they are upgraded`,
		`bucket music is in filer group "east", but filer group "south" has its name, which does not run: -claimFrom="south" if it is the former name`,
		`bucket photos is in filer group "west" too, but filer group "east" has its name`,
		`bucket gone does not exist in filer group "east", which has its name: -release=gone makes it free`,
	}, compareBucketNames(names, map[string][]string{
		"":     {"docs"},
		"east": {"music", "photos"},
		"west": {"photos"},
	}))
}
