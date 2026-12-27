package protocol

import (
	"bytes"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/consumer"
)

// joinReply is what JoinGroup v2 answers
type joinReply struct {
	errorCode  int16
	generation int32
	protocol   string
	leader     string
	memberID   string
	metadata   map[string]string // member ID → metadata, sent to the leader
}

// joinGroup sends JoinGroup v2 over connection conn; a protocol "name=m" has metadata m, "name" has
// "conn:name"
func joinGroup(t *testing.T, h *Handler, group, conn, memberID, protocolType string, protocols ...string) joinReply {
	t.Helper()
	str := func(s string) []byte { return append(binary.BigEndian.AppendUint16(nil, uint16(len(s))), s...) }
	i32 := func(v int) []byte { return binary.BigEndian.AppendUint32(nil, uint32(v)) }
	request := bytes.Join([][]byte{str(group), i32(30000), i32(60000), str(memberID), str(protocolType), i32(len(protocols))}, nil)
	for _, protocol := range protocols {
		name, metadata, found := strings.Cut(protocol, "=")
		if !found {
			metadata = conn + ":" + name
		}
		request = bytes.Join([][]byte{request, str(name), i32(len(metadata)), []byte(metadata)}, nil)
	}
	response, err := h.handleJoinGroup(&ConnectionContext{ConnectionID: conn}, 1, 2, request)
	if err != nil {
		t.Fatal(err)
	}
	r := bytes.NewReader(response[4:]) // throttle_time_ms
	read := func(v any) {
		if err := binary.Read(r, binary.BigEndian, v); err != nil {
			t.Fatalf("response %x: %v", response, err)
		}
	}
	text := func(n int) string {
		b := make([]byte, n)
		read(b)
		return string(b)
	}
	short := func() string { var n int16; read(&n); return text(int(n)) }
	reply := joinReply{metadata: map[string]string{}}
	read(&reply.errorCode)
	read(&reply.generation)
	reply.protocol, reply.leader, reply.memberID = short(), short(), short()
	var members, size int32
	read(&members)
	for range members {
		id := short()
		read(&size)
		reply.metadata[id] = text(int(size))
	}
	return reply
}

// The protocol is one that every member offers, chosen by their votes; a member that shares none, or
// is of another protocol type, is refused and the group is left as it was.
func TestJoinGroupChoosesACommonProtocol(t *testing.T) {
	h := NewTestHandlerWithMock(&FastMockHandler{})
	t.Cleanup(h.groupCoordinator.Close)

	for _, name := range []string{"cooperative-sticky", "my-assignor"} {
		joinGroup(t, h, name, "a", "", "consumer", name)
		if b := joinGroup(t, h, name, "b", "", "consumer", name); b.errorCode != ErrorCodeNone || b.protocol != name {
			t.Errorf("second member of a %s group: error %d, protocol %q", name, b.errorCode, b.protocol)
		}
	}

	a := joinGroup(t, h, "g", "a", "", "consumer", "sticky", "range")
	b := joinGroup(t, h, "g", "b", "", "consumer", "range")
	if a.protocol != "sticky" || b.protocol != "range" || b.generation <= a.generation {
		t.Fatalf("a alone got %q in generation %d, then b %q in %d: a has to join again", a.protocol, a.generation, b.protocol, b.generation)
	}
	a2 := joinGroup(t, h, "g", "a", a.memberID, "consumer", "sticky", "range")
	want := map[string]string{a.memberID: "a:range", b.memberID: "b:range"}
	if a2.protocol != "range" || a2.leader != a.memberID || len(a2.metadata) != 2 || a2.metadata[a.memberID] != want[a.memberID] || a2.metadata[b.memberID] != want[b.memberID] {
		t.Errorf("leader got protocol %q, leader %s, metadata %v, want range and %v", a2.protocol, a2.leader, a2.metadata, want)
	}

	for _, refused := range []joinReply{
		joinGroup(t, h, "g", "c", "", "consumer", "sticky", "roundrobin"),
		joinGroup(t, h, "g", "c", "", "connect", "range"),
	} {
		if refused.errorCode != ErrorCodeInconsistentGroupProtocol {
			t.Errorf("a member without a protocol in common answered %d", refused.errorCode)
		}
	}
	if group := h.groupCoordinator.GetGroup("g"); len(group.Members) != 2 || group.Generation != a2.generation || group.Protocol != "range" {
		t.Errorf("refused members changed the group: %d members, generation %d, protocol %q", len(group.Members), group.Generation, group.Protocol)
	}

	// once the group is stable the leader joining again, or a member with new metadata, rebalances
	stable := func() {
		group := h.groupCoordinator.GetGroup("s")
		group.Mu.Lock()
		defer group.Mu.Unlock()
		group.State = consumer.GroupStateStable
	}
	leader := joinGroup(t, h, "s", "a", "", "consumer", "range")
	follower := joinGroup(t, h, "s", "b", "", "consumer", "range=one")
	stable()
	if again := joinGroup(t, h, "s", "b", follower.memberID, "consumer", "range=one"); again.generation != follower.generation {
		t.Errorf("an unchanged follower moved the group to generation %d", again.generation)
	}
	if changed := joinGroup(t, h, "s", "b", follower.memberID, "consumer", "range=two"); changed.generation != follower.generation+1 {
		t.Errorf("a follower with new metadata: generation %d, want %d", changed.generation, follower.generation+1)
	}
	stable()
	if again := joinGroup(t, h, "s", "a", leader.memberID, "consumer", "range"); again.generation != follower.generation+2 {
		t.Errorf("the leader joining again: generation %d, want %d", again.generation, follower.generation+2)
	}

	// two of three prefer y
	joinGroup(t, h, "v", "a", "", "consumer", "x", "y")
	joinGroup(t, h, "v", "b", "", "consumer", "y", "x")
	if c := joinGroup(t, h, "v", "c", "", "consumer", "y", "x"); c.protocol != "y" {
		t.Errorf("three members chose %q, want y by two votes", c.protocol)
	}
}
