package protocol

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/consumer"
	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/consumer_offset"
)

// A group without members takes a commit that names none, from an admin client or a consumer that
// assigns its partitions itself. A refused commit names every partition: a reply that leaves one out
// reads as success.
func TestOffsetCommitAnswersEveryPartition(t *testing.T) {
	storage := consumer_offset.NewMemoryStorage()
	handler := &Handler{
		groupCoordinator:      consumer.NewGroupCoordinator(),
		consumerOffsetStorage: newOffsetStorageAdapter(storage),
	}
	t.Cleanup(handler.groupCoordinator.Close)

	str := func(s string) []byte { return append(binary.BigEndian.AppendUint16(nil, uint16(len(s))), s...) }
	i16 := func(v int16) []byte { return binary.BigEndian.AppendUint16(nil, uint16(v)) }
	i32 := func(v int32) []byte { return binary.BigEndian.AppendUint32(nil, uint32(v)) }
	i64 := func(v int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(v)) }

	// commit sends OffsetCommit v2 for a-0, a-1 and b-0, and expects code for each of them
	commit := func(group string, generation int32, member string, offset int64, code int16) {
		t.Helper()
		request := bytes.Join([][]byte{str(group), i32(generation), str(member), i64(-1), i32(2),
			str("a"), i32(2), i32(0), i64(offset), str(""), i32(1), i64(offset), str(""),
			str("b"), i32(1), i32(0), i64(offset), str("")}, nil)
		want := bytes.Join([][]byte{i32(2),
			str("a"), i32(2), i32(0), i16(code), i32(1), i16(code),
			str("b"), i32(1), i32(0), i16(code)}, nil)
		got, err := handler.handleOffsetCommit(1, 2, request)
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("group %q, generation %d, member %q: %v\n got  %x\n want %x", group, generation, member, err, got, want)
		}
	}
	committed := func(want int64) {
		t.Helper()
		if got, _, err := storage.FetchOffset("g", "b", 0); err != nil || got != want {
			t.Errorf("committed offset %d (%v), want %d", got, err, want)
		}
	}

	commit("g", -1, "", 10, ErrorCodeNone)
	committed(10)

	group := handler.groupCoordinator.GetOrCreateGroup("g")
	group.Members["m"] = &consumer.GroupMember{ID: "m"}
	group.Generation = 3
	commit("g", -1, "", 20, ErrorCodeUnknownMemberID)
	commit("g", 3, "gone", 20, ErrorCodeUnknownMemberID)
	commit("g", 2, "m", 20, ErrorCodeIllegalGeneration)
	committed(10)
	commit("g", 3, "m", 30, ErrorCodeNone)
	committed(30)

	commit("", -1, "", 40, ErrorCodeInvalidGroupID)
	if got, err := handler.handleOffsetCommit(1, 2, []byte{0}); err == nil {
		t.Errorf("a request that cannot be parsed was answered with %x", got)
	}
}
