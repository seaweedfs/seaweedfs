package protocol

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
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

// The response header already carries the correlation ID, so the body starts with its own first field.
func TestGroupIntrospectionResponsesMatchTheProtocol(t *testing.T) {
	handler := &Handler{groupCoordinator: consumer.NewGroupCoordinator()}
	t.Cleanup(handler.groupCoordinator.Close)
	group := handler.groupCoordinator.GetOrCreateGroup("g")
	group.State = consumer.GroupStateStable
	group.Protocol = "range"
	group.Members["m"] = &consumer.GroupMember{
		ID: "m", ClientID: "c", ClientHost: "h", Metadata: []byte("sub"),
		Assignment: []consumer.PartitionAssignment{{Topic: "t", Partition: 0}, {Topic: "t", Partition: 1}},
	}

	str := func(s string) []byte { return append(binary.BigEndian.AppendUint16(nil, uint16(len(s))), s...) }
	blob := func(b []byte) []byte { return append(binary.BigEndian.AppendUint32(nil, uint32(len(b))), b...) }
	i16 := func(v int16) []byte { return binary.BigEndian.AppendUint16(nil, uint16(v)) }
	i32 := func(v int32) []byte { return binary.BigEndian.AppendUint32(nil, uint32(v)) }
	// ConsumerProtocolAssignment: version 1, t: [0 1], no user data
	assignment := bytes.Join([][]byte{i16(1), i32(1), str("t"), i32(2), i32(0), i32(1), i32(0)}, nil)

	for version := uint16(0); version <= 4; version++ {
		var want []byte
		if version >= 1 {
			want = i32(0) // throttle_time_ms
		}
		want = bytes.Join([][]byte{want, i32(1), i16(0), str("g"), str("Stable"), str("consumer"), str("range"), i32(1), str("m")}, nil)
		if version >= 4 {
			want = append(want, i16(-1)...) // group_instance_id
		}
		want = bytes.Join([][]byte{want, str("c"), str("h"), blob([]byte("sub")), blob(assignment)}, nil)
		request := append(i32(1), str("g")...)
		if version >= 3 {
			want = append(want, i32(math.MinInt32)...) // authorized_operations
			request = append(request, 0)               // include_authorized_operations
		}
		got, err := handler.handleDescribeGroups(7, version, request)
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("DescribeGroups v%d: %v\n got  %x\n want %x", version, err, got, want)
		}
	}

	for version := uint16(0); version <= 2; version++ {
		var want []byte
		if version >= 1 {
			want = i32(0) // throttle_time_ms
		}
		want = bytes.Join([][]byte{want, i16(0), i32(1), str("g"), str("consumer")}, nil)
		got, err := handler.handleListGroups(7, version, nil)
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("ListGroups v%d: %v\n got  %x\n want %x", version, err, got, want)
		}
	}

	// the flexible versions are not implemented, so clients must not be offered them
	if handler.validateAPIVersion(uint16(APIKeyDescribeGroups), 5) == nil {
		t.Error("DescribeGroups v5 is advertised")
	}
	if handler.validateAPIVersion(uint16(APIKeyListGroups), 3) == nil {
		t.Error("ListGroups v3 is advertised")
	}
}

func TestDescribeGroupsAnswersAnUnknownGroupAsDead(t *testing.T) {
	handler := &Handler{groupCoordinator: consumer.NewGroupCoordinator()}
	t.Cleanup(handler.groupCoordinator.Close)
	group := handler.describeGroup("missing")
	if group.ErrorCode != 0 || group.State != "Dead" || group.ProtocolType != "" || len(group.Members) != 0 {
		t.Fatalf("unknown group = %+v, want no error and the Dead state", group)
	}
}
