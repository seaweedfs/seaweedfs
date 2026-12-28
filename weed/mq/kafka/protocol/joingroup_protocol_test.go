package protocol

import (
	"bytes"
	"encoding/binary"
	"strings"
	"testing"
	"time"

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

// A new protocol type is taken only by a group without members, and the leader gets each member's
// metadata for the chosen protocol, the default subscription where a member sends none
func TestJoinGroupProtocolTypeAndEmptyMetadata(t *testing.T) {
	h := NewTestHandlerWithMock(&FastMockHandler{topics: []string{"t"}})
	t.Cleanup(h.groupCoordinator.Close)

	sole := joinGroup(t, h, "p", "a", "", "consumer", "range")
	if again := joinGroup(t, h, "p", "a", sole.memberID, "connect", "range"); again.errorCode != ErrorCodeInconsistentGroupProtocol {
		t.Errorf("the only member joining again as connect answered %d", again.errorCode)
	}
	if group := h.groupCoordinator.GetGroup("p"); group.ProtocolType != "consumer" {
		t.Errorf("protocol type became %q", group.ProtocolType)
	}

	a := joinGroup(t, h, "m", "a", "", "consumer", "sticky", "range=")
	joinGroup(t, h, "m", "b", "", "consumer", "range")
	a = joinGroup(t, h, "m", "a", a.memberID, "consumer", "sticky", "range=")
	subscribeT := "\x00\x00\x00\x00\x00\x01\x00\x01t\x00\x00\x00\x00"
	if a.protocol != "range" || a.metadata[a.memberID] != subscribeT {
		t.Errorf("chose %q and sent the leader %q for itself, want range and %q", a.protocol, a.metadata[a.memberID], subscribeT)
	}
}

// Each way a rebalance starts gives the members the rebalance timeout from then, however long ago
// they joined
func TestJoinGroupRebalanceTimeoutStartsWithTheRebalance(t *testing.T) {
	h := NewTestHandlerWithMock(&FastMockHandler{})
	t.Cleanup(h.groupCoordinator.Close)
	cleanup := consumer.NewRebalanceTimeoutManager(h.groupCoordinator).CheckRebalanceTimeouts
	hourAgo := time.Now().Add(-time.Hour)

	// old puts a, the leader, and b in a group they joined an hour ago
	old := func(name string, state consumer.GroupState) (a, b joinReply, group *consumer.ConsumerGroup) {
		a = joinGroup(t, h, name, "a", "", "consumer", "range", "roundrobin")
		b = joinGroup(t, h, name, "b", "", "consumer", "range", "roundrobin")
		group = h.groupCoordinator.GetGroup(name)
		group.State, group.RebalanceStartedAt = state, hourAgo
		for _, m := range group.Members {
			m.JoinedAt = hourAgo
		}
		return
	}
	stable, preparing, completing := consumer.GroupStateStable, consumer.GroupStatePreparingRebalance, consumer.GroupStateCompletingRebalance

	for _, path := range []struct {
		name      string
		state     consumer.GroupState
		rebalance func(a, b joinReply, group *consumer.ConsumerGroup)
		members   int
	}{
		{"a member joins", stable, func(a, b joinReply, g *consumer.ConsumerGroup) {
			joinGroup(t, h, g.ID, "c", "", "consumer", "range")
		}, 3},
		{"the leader joins again", stable, func(a, b joinReply, g *consumer.ConsumerGroup) {
			joinGroup(t, h, g.ID, "a", a.memberID, "consumer", "range", "roundrobin")
		}, 2},
		{"an expired member is found at a join", stable, func(a, b joinReply, g *consumer.ConsumerGroup) {
			g.Members[b.memberID].LastHeartbeat = hourAgo
			joinGroup(t, h, g.ID, "a", a.memberID, "consumer", "range", "roundrobin")
		}, 1},
		{"a member joins before the leader syncs", completing, func(a, b joinReply, g *consumer.ConsumerGroup) {
			joinGroup(t, h, g.ID, "c", "", "consumer", "range")
		}, 3},
		{"the protocol changes", preparing, func(a, b joinReply, g *consumer.ConsumerGroup) {
			joinGroup(t, h, g.ID, "c", "", "consumer", "roundrobin")
		}, 3},
		{"the leader's assignment misses a member", completing, func(a, b joinReply, g *consumer.ConsumerGroup) {
			request := buildSyncGroupV5Request(g.ID, g.Generation, a.memberID, "consumer", "range", []GroupAssignment{{MemberID: a.memberID}})
			if _, err := h.handleSyncGroup(1, 5, request); err != nil {
				t.Fatal(err)
			}
		}, 2},
		{"a member leaves", stable, func(a, b joinReply, g *consumer.ConsumerGroup) {
			str := func(s string) []byte { return append(binary.BigEndian.AppendUint16(nil, uint16(len(s))), s...) }
			if _, err := h.handleLeaveGroup(1, 2, append(str(g.ID), str(b.memberID)...)); err != nil {
				t.Fatal(err)
			}
		}, 1},
	} {
		a, b, group := old(path.name, path.state)
		path.rebalance(a, b, group)
		cleanup()
		if len(group.Members) != path.members {
			t.Errorf("%s: %d members after the cleanup, want %d", path.name, len(group.Members), path.members)
		}
	}

	// one that does not join again is evicted once the timeout has passed since the rebalance started
	a, b, group := old("late", stable)
	group.Members[b.memberID].RebalanceTimeout = 1000
	joinGroup(t, h, "late", "a", a.memberID, "consumer", "range", "roundrobin")
	cleanup()
	if len(group.Members) != 2 {
		t.Fatalf("%d members right after the rebalance started, want 2", len(group.Members))
	}
	time.Sleep(1100 * time.Millisecond)
	cleanup()
	if len(group.Members) != 1 || group.Members[a.memberID] == nil {
		t.Errorf("%d members after the timeout, want the one that joined again", len(group.Members))
	}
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

	// a name listed twice is still offered by one member
	joinGroup(t, h, "d", "a", "", "consumer", "x", "x", "z")
	joinGroup(t, h, "d", "b", "", "consumer", "z")
	if c := joinGroup(t, h, "d", "c", "", "consumer", "x"); c.errorCode != ErrorCodeInconsistentGroupProtocol {
		t.Errorf("a protocol that one of two members lacks answered %d", c.errorCode)
	}
}

// The gateway does not wait for the other members before it answers the leader, so the leader can
// complete a generation they have not joined; their next heartbeat asks them to join it
func TestHeartbeatOfAGenerationTheLeaderCompletedAlone(t *testing.T) {
	h := NewTestHandlerWithMock(&FastMockHandler{})
	t.Cleanup(h.groupCoordinator.Close)
	group := func() *consumer.ConsumerGroup { return h.groupCoordinator.GetGroup("r") }
	stable := func() {
		group().Mu.Lock()
		defer group().Mu.Unlock()
		group().State = consumer.GroupStateStable
	}
	heartbeat := func(generation int32, memberID string) int16 {
		str := func(s string) []byte { return append(binary.BigEndian.AppendUint16(nil, uint16(len(s))), s...) }
		request := bytes.Join([][]byte{str("r"), binary.BigEndian.AppendUint32(nil, uint32(generation)), str(memberID)}, nil)
		response, err := h.handleHeartbeat(1, 0, request)
		if err != nil {
			t.Fatal(err)
		}
		return int16(binary.BigEndian.Uint16(response))
	}

	leader := joinGroup(t, h, "r", "a", "", "consumer", "range")
	follower := joinGroup(t, h, "r", "b", "", "consumer", "range")
	stable()
	again := joinGroup(t, h, "r", "a", leader.memberID, "consumer", "range")
	stable()
	if again.generation != follower.generation+1 {
		t.Fatalf("the leader joining again: generation %d, want %d", again.generation, follower.generation+1)
	}
	if code := heartbeat(follower.generation, follower.memberID); code != ErrorCodeRebalanceInProgress {
		t.Errorf("heartbeat of the generation before: error %d, want %d", code, ErrorCodeRebalanceInProgress)
	}
	if rejoined := joinGroup(t, h, "r", "b", follower.memberID, "consumer", "range"); rejoined.generation != again.generation {
		t.Errorf("the follower joining again: generation %d, want %d", rejoined.generation, again.generation)
	}
	if code := heartbeat(again.generation+1, follower.memberID); code != ErrorCodeIllegalGeneration {
		t.Errorf("heartbeat of a generation to come: error %d, want %d", code, ErrorCodeIllegalGeneration)
	}
}

// A member with new metadata after the leader was sent the others' starts the generation again, so
// the leader assigns with what it sent last
func TestJoinGroupNewMetadataWhileTheLeaderAssigns(t *testing.T) {
	h := NewTestHandlerWithMock(&FastMockHandler{})
	t.Cleanup(h.groupCoordinator.Close)

	leader := joinGroup(t, h, "c", "a", "", "consumer", "range")
	follower := joinGroup(t, h, "c", "b", "", "consumer", "range=one")
	assigning := joinGroup(t, h, "c", "a", leader.memberID, "consumer", "range")
	if state := h.groupCoordinator.GetGroup("c").State; state != consumer.GroupStateCompletingRebalance {
		t.Fatalf("group is %s after the leader joined, want CompletingRebalance", state)
	}
	if same := joinGroup(t, h, "c", "b", follower.memberID, "consumer", "range=one"); same.generation != assigning.generation {
		t.Errorf("an unchanged follower: generation %d, want %d", same.generation, assigning.generation)
	}
	if changed := joinGroup(t, h, "c", "b", follower.memberID, "consumer", "range=two"); changed.generation != assigning.generation+1 {
		t.Errorf("a follower with new metadata: generation %d, want %d", changed.generation, assigning.generation+1)
	}
	if again := joinGroup(t, h, "c", "a", leader.memberID, "consumer", "range"); again.metadata[follower.memberID] != "two" {
		t.Errorf("the leader got the follower's metadata %q, want two", again.metadata[follower.memberID])
	}
}

// The same after a stable group's leader joins again: it was sent the others' metadata at once
func TestJoinGroupNewMetadataAfterTheLeaderRejoined(t *testing.T) {
	h := NewTestHandlerWithMock(&FastMockHandler{})
	t.Cleanup(h.groupCoordinator.Close)

	leader := joinGroup(t, h, "rejoined-leader", "a", "", "consumer", "sticky", "range")
	follower := joinGroup(t, h, "rejoined-leader", "b", "", "consumer", "sticky", "range=one")
	group := h.groupCoordinator.GetGroup("rejoined-leader")
	group.State = consumer.GroupStateStable
	again := joinGroup(t, h, "rejoined-leader", "a", leader.memberID, "consumer", "range")
	if follower.protocol != "sticky" || again.protocol != "range" {
		t.Fatalf("protocol %q before the leader joined again and %q after, want sticky and range", follower.protocol, again.protocol)
	}
	if changed := joinGroup(t, h, "rejoined-leader", "b", follower.memberID, "consumer", "sticky", "range=two"); changed.generation != again.generation+1 {
		t.Errorf("a follower with new metadata after the leader joined again: generation %d, want %d", changed.generation, again.generation+1)
	}
	stale := buildSyncGroupV5Request("rejoined-leader", again.generation, leader.memberID, "consumer", "range",
		[]GroupAssignment{{MemberID: leader.memberID, Assignment: []byte{0}}, {MemberID: follower.memberID, Assignment: []byte{0}}})
	response, err := h.handleSyncGroup(1, 5, stale)
	if err != nil {
		t.Fatal(err)
	}
	if code := syncGroupResponseErrorCode(t, response, 5); code != ErrorCodeRebalanceInProgress || group.State == consumer.GroupStateStable {
		t.Errorf("the leader's SyncGroup with the old metadata: error %d, group %s", code, group.State)
	}
}

// As in Kafka, only the leader assigns: a follower's SyncGroup with assignments waits for the leader's
func TestSyncGroupFollowerAssignmentsAreIgnored(t *testing.T) {
	h := NewTestHandlerWithMock(&FastMockHandler{})
	t.Cleanup(h.groupCoordinator.Close)

	leader := joinGroup(t, h, "follower-assigns", "a", "", "consumer", "cooperative-sticky")
	follower := joinGroup(t, h, "follower-assigns", "b", "", "consumer", "cooperative-sticky")
	assigning := joinGroup(t, h, "follower-assigns", "a", leader.memberID, "consumer", "cooperative-sticky")
	group := h.groupCoordinator.GetGroup("follower-assigns")
	assignments := []GroupAssignment{{MemberID: leader.memberID, Assignment: []byte{0}}, {MemberID: follower.memberID, Assignment: []byte{0}}}
	sync := func(memberID string) int16 {
		request := buildSyncGroupV5Request("follower-assigns", assigning.generation, memberID, "consumer", "cooperative-sticky", assignments)
		response, err := h.handleSyncGroup(1, 5, request)
		if err != nil {
			t.Fatal(err)
		}
		return syncGroupResponseErrorCode(t, response, 5)
	}

	if code := sync(follower.memberID); code != ErrorCodeRebalanceInProgress || group.State != consumer.GroupStateCompletingRebalance {
		t.Errorf("the follower's SyncGroup with assignments: error %d, group %s", code, group.State)
	}
	if code := sync(leader.memberID); code != ErrorCodeNone || group.State != consumer.GroupStateStable {
		t.Errorf("the leader's SyncGroup: error %d, group %s", code, group.State)
	}
}
