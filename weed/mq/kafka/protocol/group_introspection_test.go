package protocol

import (
	"fmt"
	"sort"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/consumer"
)

func TestListGroupsReturnsGroupsInSortedOrder(t *testing.T) {
	handler := &Handler{groupCoordinator: consumer.NewGroupCoordinator()}
	t.Cleanup(handler.groupCoordinator.Close)

	for i := 0; i < 200; i++ {
		handler.groupCoordinator.GetOrCreateGroup(fmt.Sprintf("group-%x", i*7919))
	}

	groups := handler.listAllGroups(nil)
	if len(groups) != 200 {
		t.Fatalf("listAllGroups returned %d groups, want 200", len(groups))
	}
	if !sort.SliceIsSorted(groups, func(i, j int) bool { return groups[i].GroupID < groups[j].GroupID }) {
		t.Fatalf("listAllGroups is not sorted by group ID")
	}
}
