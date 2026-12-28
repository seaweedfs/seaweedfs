package topology

import (
	"bytes"
	"testing"

	"github.com/seaweedfs/raft"
	raftpb "github.com/seaweedfs/raft/protobuf"
	"google.golang.org/protobuf/proto"
)

type answeringTransporter struct {
	raft.Transporter
	term uint64
}

func (a *answeringTransporter) SendAppendEntriesRequest(raft.Server, *raft.Peer, *raft.AppendEntriesRequest) *raft.AppendEntriesResponse {
	if a.term == 0 {
		return nil
	}
	data, _ := proto.Marshal(&raftpb.AppendEntriesResponse{Term: a.term})
	resp := &raft.AppendEntriesResponse{}
	if _, err := resp.Decode(bytes.NewReader(data)); err != nil {
		panic(err)
	}
	return resp
}

func TestOnlyAnswersOfTheSameTermConfirmALeader(t *testing.T) {
	inner := &answeringTransporter{}
	transporter := &RaftTransporter{Transporter: inner}
	for _, tc := range []struct {
		answered  uint64
		confirmed bool
	}{{0, false}, {8, false}, {7, true}} {
		inner.term = tc.answered
		transporter.SendAppendEntriesRequest(nil, &raft.Peer{Name: "m2"}, &raft.AppendEntriesRequest{Term: 7})
		if got := !transporter.confirmedAt("m2").IsZero(); got != tc.confirmed {
			t.Errorf("answer in term %d: confirmed %v", tc.answered, got)
		}
	}
	if !transporter.confirmedAt("m3").IsZero() {
		t.Error("m3 never answered")
	}
}
