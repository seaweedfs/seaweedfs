package volume

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/replication"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
)

// retryRig is a host whose replication volume runs on a real WALStore with
// inherited entries, with real replica listeners on WALStores. No epoch table
// is installed at first, so a primary admission's epoch start is refused and
// its fact kept for the retry.
type retryRig struct {
	h     *Host
	rv    *replication.ReplicationVolume
	addrs [2]string
}

func newRetryRig(t *testing.T) *retryRig {
	t.Helper()
	dir := t.TempDir()
	primary, err := storage.CreateWALStore(filepath.Join(dir, "p.wal"), 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = primary.Close() })
	for i := 1; i <= 3; i++ {
		if _, err := primary.Write(uint32(i), bytes.Repeat([]byte{byte(i)}, 4096)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := primary.Sync(); err != nil {
		t.Fatal(err)
	}
	r := &retryRig{}
	for i := range r.addrs {
		s, err := storage.CreateWALStore(filepath.Join(dir, "r"+string(rune('a'+i))+".wal"), 64, 4096)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		l, err := transport.NewReplicaListener("127.0.0.1:0", s)
		if err != nil {
			t.Fatal(err)
		}
		l.Serve()
		t.Cleanup(l.Stop)
		r.addrs[i] = l.Addr()
	}
	// Created after the listeners, so it closes before they stop (a listener
	// waits for the connections the primary's executors hold).
	r.rv = replication.NewReplicationVolume("v1", primary)
	t.Cleanup(func() { _ = r.rv.Close() })
	h, err := New(Config{MasterAddr: "127.0.0.1:1", ServerID: "s1", VolumeID: "v1", ReplicaID: "r1", DataAddr: "127.0.0.1:19403", CtrlAddr: "127.0.0.1:19404"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	if err := h.SetSelfFence(roleListener{}); err != nil {
		t.Fatal(err)
	}
	h.replicationMu.Lock()
	h.replication = r.rv
	h.replicationMu.Unlock()
	r.h = h
	return r
}

// installTable installs the epoch table, so an epoch start can be written.
func (r *retryRig) installTable(t *testing.T) {
	t.Helper()
	table, err := transport.LoadEpochTable("", "v1")
	if err != nil {
		t.Fatal(err)
	}
	r.rv.SetEpochTable(table)
}

func storeID(b byte) []byte { return bytes.Repeat([]byte{b}, 16) }

// line is the primary fact at epoch 2 with one peer.
func line(gen uint64, peer, addr string, ev uint64, store []byte) *control.AssignmentFact {
	f := primaryLine(2)
	f.PrimaryKind = control.PrimaryKind_PRIMARY_KIND_FORCED // no probe evidence needed for this test
	f.PeerSetGeneration = gen
	f.Peers = []*control.ReplicaDescriptor{{ReplicaId: peer, DataAddr: addr, CtrlAddr: addr, Epoch: 2, EndpointVersion: ev, StoreId: store}}
	return f
}

type retryPath struct {
	name  string
	newer func(r *retryRig) *control.AssignmentFact
	check func(t *testing.T, r *retryRig)
}

func retryPaths() []retryPath {
	return []retryPath{
		{"replaced peer store", func(r *retryRig) *control.AssignmentFact {
			return line(1, "r2", r.addrs[0], 1, storeID(0xbb))
		}, func(t *testing.T, r *retryRig) {
			if got, ok := r.rv.PeerExpectedStore("r2"); !ok || got != storage.StoreIDFromBytes(storeID(0xbb)) {
				t.Fatalf("expected store of r2 is %x (present %v); want the replacement bb..", got[:2], ok)
			}
		}},
		{"endpoint change", func(r *retryRig) *control.AssignmentFact {
			return line(2, "r2", r.addrs[1], 2, storeID(0xaa))
		}, func(t *testing.T, r *retryRig) {
			for _, p := range r.rv.PeerStatuses() {
				if p.ReplicaID == "r2" && (p.EndpointVersion != 2 || p.DataAddr != r.addrs[1]) {
					t.Fatalf("r2 at endpoint version %d %s; want the newer 2 %s", p.EndpointVersion, p.DataAddr, r.addrs[1])
				}
			}
		}},
		{"new replica set", func(r *retryRig) *control.AssignmentFact {
			return line(2, "r3", r.addrs[1], 1, storeID(0xcc))
		}, func(t *testing.T, r *retryRig) {
			for _, p := range r.rv.PeerStatuses() {
				if p.ReplicaID == "r2" {
					t.Fatal("r2 is back in the replica set after the newer set without it")
				}
			}
			if _, ok := r.rv.PeerExpectedStore("r3"); !ok {
				t.Fatal("r3 is missing from the replica set")
			}
		}},
	}
}

// A refused epoch start whose fact is kept while a newer fact (replacement
// store, endpoint change, new replica set) is applied right after: the retry
// must not replay the older fact over it.
func TestAKeptEpochStartIsNotReplayedAfterANewerApply(t *testing.T) {
	for _, path := range retryPaths() {
		t.Run(path.name, func(t *testing.T) {
			r := newRetryRig(t)
			older := line(1, "r2", r.addrs[0], 1, storeID(0xaa))
			applied := make(chan struct{})
			r.h.testBeforeEpochStartRetain = func() {
				r.h.testBeforeEpochStartRetain = nil
				r.installTable(t)
				go func() { r.h.applyFact(path.newer(r)); close(applied) }()
			}
			r.h.applyFact(older) // refused (no epoch table yet); the newer fact waits for it, then applies
			select {
			case <-applied:
			case <-time.After(30 * time.Second):
				t.Fatal("the newer fact did not apply")
			}
			r.h.retryEpochStart()
			path.check(t, r)
		})
	}
}

// A kept fact's replay that passed its apply-sequence check, with a newer fact
// arriving at that moment: the newer one applies after the replay finishes,
// so its state is the one left.
func TestAReplayPastItsCheckIsNotOvertakenByANewerFact(t *testing.T) {
	for _, path := range retryPaths() {
		t.Run(path.name, func(t *testing.T) {
			r := newRetryRig(t)
			older := line(1, "r2", r.addrs[0], 1, storeID(0xaa))
			r.h.applyFact(older) // refused (no epoch table yet), kept
			if r.h.epochStartRetryFact == nil {
				t.Fatal("the refused fact was not kept")
			}
			r.installTable(t)
			applied := make(chan struct{})
			r.h.testAfterApplySeqCheck = func() {
				r.h.testAfterApplySeqCheck = nil
				go func() { r.h.applyFact(path.newer(r)); close(applied) }()
				select { // the newer fact gets every chance to overtake
				case <-applied:
				case <-time.After(300 * time.Millisecond):
				}
			}
			r.h.retryEpochStart()
			select {
			case <-applied:
			case <-time.After(30 * time.Second):
				t.Fatal("the newer fact did not apply")
			}
			path.check(t, r)
		})
	}
}
