package topology

import (
	"sync"
	"time"

	"github.com/seaweedfs/raft"
)

// RaftTransporter remembers when each peer was last asked and still took this
// master for the leader. Peer.LastActivity also counts the answers of peers
// that follow a later leader.
type RaftTransporter struct {
	raft.Transporter
	mu        sync.Mutex
	confirmed map[string]time.Time
}

func (t *RaftTransporter) SendAppendEntriesRequest(server raft.Server, peer *raft.Peer, req *raft.AppendEntriesRequest) *raft.AppendEntriesResponse {
	asked := time.Now()
	resp := t.Transporter.SendAppendEntriesRequest(server, peer, req)
	if resp != nil && resp.Term() == req.Term {
		t.mu.Lock()
		defer t.mu.Unlock()
		if t.confirmed == nil {
			t.confirmed = make(map[string]time.Time)
		}
		if asked.After(t.confirmed[peer.Name]) {
			t.confirmed[peer.Name] = asked
		}
	}
	return resp
}

func (t *RaftTransporter) confirmedAt(peer string) time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.confirmed[peer]
}
