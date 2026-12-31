package iceberg

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/admin/plugin"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"google.golang.org/protobuf/encoding/protojson"
)

// During a rolling upgrade an old worker may serve a descriptor refresh. The
// admin keeps a stored descriptor unless the new one's version is not lower,
// so a form that gains a field must raise DescriptorVersion, or the old
// worker's form replaces it and the field disappears from the admin.
func TestDescriptorIsNotReplacedByAnOlderWorkersForm(t *testing.T) {
	store, err := plugin.NewConfigStore("")
	if err != nil {
		t.Fatal(err)
	}
	current := (&Handler{}).Descriptor()
	if err := store.SaveDescriptor(jobType, current); err != nil {
		t.Fatal(err)
	}
	// version 4 was the last without spatial_tier_min_files
	old := &plugin_pb.JobTypeDescriptor{JobType: jobType, DescriptorVersion: 4}
	if err := store.SaveDescriptor(jobType, old); err != nil {
		t.Fatal(err)
	}
	got, err := store.LoadDescriptor(jobType)
	if err != nil {
		t.Fatal(err)
	}
	text, err := protojson.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"row_group_size_mb", "compact_full_bins", "compact_max_input_mb", "spatial_tier_min_files", "spatial_tier_max_input_mb"} {
		if !strings.Contains(string(text), field) {
			t.Errorf("an older worker's version-%d form replaced the version-%d descriptor: %s is gone",
				old.DescriptorVersion, current.DescriptorVersion, field)
		}
	}
}
