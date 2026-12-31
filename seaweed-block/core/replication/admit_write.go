package replication

import "fmt"

// ackers is what AdmitWrite reads: the mode, and the peers of the last
// membership change. It has them apart from v.mu, which a change holds while
// it waits for a peer to answer: a write must not wait that long.
type ackers struct {
	mode  DurabilityMode
	peers []*ReplicaPeer
}

func (v *ReplicationVolume) publishAckersLocked() {
	a := &ackers{mode: v.durabilityMode, peers: make([]*ReplicaPeer, 0, len(v.peers))}
	for _, peer := range v.peers {
		a.peers = append(a.peers, peer)
	}
	v.ackers.Store(a)
}

// AdmitWrite (durable.WriteAdmitter) refuses a write that too few peers could
// acknowledge now, with the error that its acknowledgement would end with. A
// guest repeats each refused write, some hundreds of times a second. With all
// those copies in the log, the primary's checkpoint passes the end of a peer
// that lacks a few entries, and only a rebuild brings that peer back. A write
// that is admitted can still go unacknowledged: a peer can fail after this.
func (v *ReplicationVolume) AdmitWrite() error {
	a := v.ackers.Load()
	if a == nil || a.mode == DurabilityBestEffort {
		return nil
	}
	required, kind := len(a.peers), ErrDurabilityBarrierFailed
	if a.mode == DurabilitySyncQuorum {
		required, kind = (len(a.peers)+1)/2, ErrDurabilityQuorumLost
	}
	ready := 0
	var cause error
	for _, peer := range a.peers {
		if peer.countsTowardAcks() {
			ready++
		} else if cause == nil {
			cause = fmt.Errorf("replication: peer %s is not write-ack eligible (%s)", peer.Target().ReplicaID, peer.State())
		}
	}
	if ready >= required {
		return nil
	}
	return durabilityAckError(kind, "write", ready+1, required+1, cause)
}
