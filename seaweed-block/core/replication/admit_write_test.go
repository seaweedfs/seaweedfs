package replication

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// AdmitWrite says of a write what its acknowledgement would: refused, for the
// same reason, when fewer peers are healthy than the mode needs.
func TestAdmitWriteSaysWhatTheAcknowledgementWould(t *testing.T) {
	for _, tc := range []struct {
		mode  DurabilityMode
		peers int
		down  []string
		want  error
	}{
		{DurabilityBestEffort, 2, []string{"r2", "r3"}, nil},
		{DurabilitySyncQuorum, 2, nil, nil},
		{DurabilitySyncQuorum, 2, []string{"r2"}, nil},
		{DurabilitySyncQuorum, 2, []string{"r2", "r3"}, ErrDurabilityQuorumLost},
		{DurabilitySyncQuorum, 1, []string{"r2"}, ErrDurabilityQuorumLost},
		{DurabilitySyncAll, 2, nil, nil},
		{DurabilitySyncAll, 2, []string{"r3"}, ErrDurabilityBarrierFailed},
	} {
		t.Run(tc.mode.String(), func(t *testing.T) {
			addr2, _ := replicaHarness(t, "r2")
			addr3, _ := replicaHarness(t, "r3")
			v := volumeHarness(t, "vol1")
			v.SetDurabilityMode(tc.mode)
			if err := v.AdmitWrite(); err != nil {
				t.Fatalf("with no peers: %v", err)
			}
			targets := []ReplicaTarget{targetFor("r2", addr2, 1, 1), targetFor("r3", addr3, 1, 1)}
			if err := v.UpdateReplicaSet(1, targets[:tc.peers]); err != nil {
				t.Fatal(err)
			}
			for _, id := range tc.down {
				v.peers[id].Invalidate("test")
			}
			lsn, err := v.store.Write(0, make([]byte, 4096))
			if err != nil {
				t.Fatal(err)
			}
			admitted, acked := v.AdmitWrite(), v.OnLocalWrite(t.Context(), LocalWrite{LBA: 0, LSN: lsn, Data: make([]byte, 4096)})
			if !errors.Is(admitted, tc.want) || !errors.Is(acked, tc.want) {
				t.Fatalf("%v down: admitted %v, acknowledged %v; want %v for both", tc.down, admitted, acked, tc.want)
			}
			for _, id := range tc.down {
				v.peers[id].SetState(ReplicaHealthy)
			}
			if err := v.AdmitWrite(); err != nil {
				t.Fatalf("the peers are back: %v", err)
			}
		})
	}
}

// A membership change waits for a peer that does not answer. A write is told
// at once that it cannot be acknowledged, not after that wait.
func TestAdmitWriteDoesNotWaitForAMembershipChange(t *testing.T) {
	addr, _ := replicaHarness(t, "r2")
	v := volumeHarness(t, "vol1")
	v.SetDurabilityMode(DurabilitySyncQuorum)
	if err := v.UpdateReplicaSet(1, []ReplicaTarget{targetFor("r2", addr, 1, 1)}); err != nil {
		t.Fatal(err)
	}
	if _, err := v.store.Write(0, make([]byte, 4096)); err != nil { // something for the new peer to confirm
		t.Fatal(err)
	}
	silent := waits.Listen(t)
	changed := make(chan error, 1)
	go func() {
		changed <- v.UpdateReplicaSet(2, []ReplicaTarget{targetFor("r2", silent.Addr().String(), 1, 2)})
	}()
	conn, err := silent.Accept() // the change now waits for this peer, and holds v.mu
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := waits.Deadline(t, t.Context(), 2*time.Second)
	defer cancel()
	answer := make(chan error, 1)
	go func() { answer <- v.AdmitWrite() }()
	if _, err := waits.Recv(ctx, "the answer to a write during the change", answer); err != nil {
		t.Error(err)
	}
	_ = conn.Close()
	if err := <-changed; err != nil {
		t.Fatal(err)
	}
	if err := v.AdmitWrite(); !errors.Is(err, ErrDurabilityQuorumLost) || errors.Is(err, context.Canceled) {
		t.Fatalf("after a change whose peer did not answer: %v; want %v", err, ErrDurabilityQuorumLost)
	}
}
