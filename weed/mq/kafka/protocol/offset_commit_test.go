package protocol

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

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
}

// failingCommits is a storage whose writes fail
type failingCommits struct{ ConsumerOffsetStorage }

func (failingCommits) CommitOffset(string, string, int32, int64, string) error {
	return errors.New("filer unavailable")
}

// An offset that cannot be stored is not committed, and the client is asked to try again. A request
// cut short commits nothing.
func TestOffsetCommitKeepsOnlyWhatIsStored(t *testing.T) {
	storage := consumer_offset.NewMemoryStorage()
	handler := &Handler{
		groupCoordinator:      consumer.NewGroupCoordinator(),
		consumerOffsetStorage: failingCommits{newOffsetStorageAdapter(storage)},
	}
	t.Cleanup(handler.groupCoordinator.Close)
	str := func(s string) []byte { return append(binary.BigEndian.AppendUint16(nil, uint16(len(s))), s...) }
	i32 := func(v int32) []byte { return binary.BigEndian.AppendUint32(nil, uint32(v)) }
	i64 := func(v int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(v)) }
	// OffsetCommit v2 for a-0 and a-1
	request := bytes.Join([][]byte{str("g"), i32(-1), str(""), i64(-1), i32(1),
		str("a"), i32(2), i32(0), i64(7), str("m"), i32(1), i64(7), str("m")}, nil)

	want := bytes.Join([][]byte{i32(1), str("a"), i32(2),
		i32(0), binary.BigEndian.AppendUint16(nil, uint16(ErrorCodeCoordinatorNotAvailable)),
		i32(1), binary.BigEndian.AppendUint16(nil, uint16(ErrorCodeCoordinatorNotAvailable))}, nil)
	got, err := handler.handleOffsetCommit(1, 2, request)
	if err != nil || !bytes.Equal(got, want) {
		t.Errorf("failed write: %v\n got  %x\n want %x", err, got, want)
	}
	if kept := handler.groupCoordinator.GetOrCreateGroup("g").OffsetCommits; len(kept) != 0 {
		t.Errorf("an offset that was not stored is kept: %v", kept)
	}

	handler.consumerOffsetStorage = newOffsetStorageAdapter(storage)
	// cut inside the last metadata, inside the second partition, and before the topics
	for _, cut := range []int{len(request) - 1, len(request) - 8, len(str("g")) + 4 + len(str("")) + 8} {
		if got, err := handler.handleOffsetCommit(1, 2, request[:cut]); err == nil {
			t.Errorf("the first %d bytes of %d were answered with %x", cut, len(request), got)
		}
		if offset, _, err := storage.FetchOffset("g", "a", 0); err != nil || offset != -1 {
			t.Errorf("the first %d bytes of %d committed offset %d (%v)", cut, len(request), offset, err)
		}
	}
}

// Kafka closes the connection on a request it cannot parse: a reply would read as success.
func TestOffsetCommitThatCannotBeParsedClosesTheConnection(t *testing.T) {
	h := NewTestHandlerWithMock(&FastMockHandler{})
	t.Cleanup(h.groupCoordinator.Close)
	server, client := net.Pipe()
	done := make(chan error, 1)
	go func() { done <- h.HandleConn(context.Background(), server) }()
	defer func() {
		client.Close()
		<-done
	}()
	client.SetDeadline(time.Now().Add(5 * time.Second))

	// OffsetCommit v2, correlation 1, empty client id, a body that ends after the group id
	frame := []byte{0, 8, 0, 2, 0, 0, 0, 1, 0, 0, 0, 1, 'g'}
	if _, err := client.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(frame))), frame...)); err != nil {
		t.Fatal(err)
	}
	reply := make([]byte, 64)
	if n, err := client.Read(reply); err != io.EOF {
		t.Errorf("expected the connection to be closed, got %x (%v)", reply[:n], err)
	}
}

// The handler of the test gateway stores commits, or every commit to it is refused.
func TestOffsetCommitIsStoredByTheTestHandler(t *testing.T) {
	h := NewTestHandlerWithMock(&FastMockHandler{})
	t.Cleanup(h.groupCoordinator.Close)
	key := ConsumerOffsetKey{Topic: "a", ConsumerGroup: "g"}
	if err := h.commitOffsetToSMQ(key, 5, ""); err != nil {
		t.Fatal(err)
	}
	if offset, _, err := h.fetchOffsetFromSMQ(key); err != nil || offset != 5 {
		t.Errorf("committed offset %d (%v), want 5", offset, err)
	}
}
