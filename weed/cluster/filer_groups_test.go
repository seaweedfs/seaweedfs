package cluster

import (
	"slices"
	"testing"
)

func TestListFilerGroups(t *testing.T) {
	c := NewCluster()
	if groups := c.ListFilerGroups(FilerType); len(groups) != 0 {
		t.Fatalf("groups of an empty cluster: %q", groups)
	}
	c.AddClusterNode("b", FilerType, "", "", "b1:8888", "v")
	c.AddClusterNode("", FilerType, "", "", "d1:8888", "v")
	c.AddClusterNode("a", FilerType, "", "", "a1:8888", "v")
	c.AddClusterNode("a", FilerType, "", "", "a2:8888", "v")
	c.AddClusterNode("s", S3Type, "", "", "s1:8333", "v")
	if groups := c.ListFilerGroups(FilerType); !slices.Equal(groups, []FilerGroupName{"", "a", "b"}) {
		t.Errorf("filer groups %q", groups)
	}
	if groups := c.ListFilerGroups(S3Type); !slices.Equal(groups, []FilerGroupName{"s"}) {
		t.Errorf("s3 groups %q", groups)
	}
	c.RemoveClusterNode("b", FilerType, "b1:8888")
	if groups := c.ListFilerGroups(FilerType); !slices.Equal(groups, []FilerGroupName{"", "a"}) {
		t.Errorf("filer groups %q after the last filer of b left", groups)
	}
	if groups := c.ListFilerGroups(MasterType); groups != nil {
		t.Errorf("masters have groups %q", groups)
	}
}
