package volume

import (
	"bytes"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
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
	h       *Host
	rv      *replication.ReplicationVolume
	primary *storage.WALStore
	addrs   [2]string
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
	r := &retryRig{primary: primary}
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
	r.rv.UseLegacyExecutors()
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

// publish publishes the replication volume to the host; a refusal fails the
// test.
func (r *retryRig) publish(t *testing.T) {
	t.Helper()
	if err := r.h.SetReplicationVolume(r.rv); err != nil {
		t.Fatal(err)
	}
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
	return lineAt(2, gen, peer, addr, ev, store)
}

// lineAt is the primary fact at epoch with one peer.
func lineAt(epoch, gen uint64, peer, addr string, ev uint64, store []byte) *control.AssignmentFact {
	f := primaryLine(epoch)
	f.PrimaryKind = control.PrimaryKind_PRIMARY_KIND_FORCED // no probe evidence needed for this test
	f.PeerSetGeneration = gen
	f.Peers = []*control.ReplicaDescriptor{{ReplicaId: peer, DataAddr: addr, CtrlAddr: addr, Epoch: epoch, EndpointVersion: ev, StoreId: store}}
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
			found := false
			for _, p := range r.rv.PeerStatuses() {
				if p.ReplicaID == "r2" {
					found = true
					if p.EndpointVersion != 2 || p.DataAddr != r.addrs[1] {
						t.Fatalf("r2 at endpoint version %d %s; want the newer 2 %s", p.EndpointVersion, p.DataAddr, r.addrs[1])
					}
				}
			}
			if !found {
				t.Fatal("r2 is missing from the replica set")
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

// A stale replay (another fact applied since it was kept) changes no gate: a
// newer fact that set an ack-profile refusal and installed a replacement
// peer store keeps both after the old fact's retry.
func TestAStaleReplayLeavesTheAdmissionGates(t *testing.T) {
	r := newRetryRig(t)
	older := line(1, "r2", r.addrs[0], 1, storeID(0xaa)) // the host's own ack profile
	r.h.applyFact(older)                                 // refused (no epoch table yet), kept
	if r.h.epochStartRetryFact == nil {
		t.Fatal("the refused fact was not kept")
	}
	r.installTable(t)
	newer := line(1, "r2", r.addrs[0], 1, storeID(0xbb))
	newer.AckProfile = "sync-quorum" // another profile than the host's: the line is refused service
	r.h.applyFact(newer)
	refusal := r.h.AckProfileRefusal()
	if refusal == "" {
		t.Fatal("the newer fact under another ack profile set no refusal")
	}
	r.h.retryEpochStart()
	if got := r.h.AckProfileRefusal(); got != refusal {
		t.Fatalf("the stale replay changed the ack-profile refusal to %q; want %q kept", got, refusal)
	}
	if got, _ := r.rv.PeerExpectedStore("r2"); got != storage.StoreIDFromBytes(storeID(0xbb)) {
		t.Fatalf("the stale replay restored expected store %x; want the replacement bb..", got[:2])
	}
}

// A newer fact that writes its gates and then defers (local readiness
// blocked) still supersedes an older kept fact: the older one's retry is
// stale and changes no gate.
func TestADeferredNewerFactMakesAKeptReplayStale(t *testing.T) {
	r := newRetryRig(t)
	older := line(1, "r2", r.addrs[0], 1, storeID(0xaa)) // the host's own ack profile
	r.h.applyFact(older)                                 // refused (no epoch table yet), kept
	if r.h.epochStartRetryFact == nil {
		t.Fatal("the refused fact was not kept")
	}
	r.installTable(t)
	r.h.BlockLocalReadiness("test: recovery pending")
	newer := line(1, "r2", r.addrs[0], 1, storeID(0xbb))
	newer.AckProfile = "sync-quorum" // another profile: the line is refused service
	r.h.applyFact(newer)             // writes the refusal, then defers on readiness
	refusal := r.h.AckProfileRefusal()
	if refusal == "" {
		t.Fatal("the deferred newer fact set no ack-profile refusal")
	}
	r.h.retryEpochStart()
	if got := r.h.AckProfileRefusal(); got != refusal {
		t.Fatalf("the older kept fact's retry changed the refusal to %q while a newer fact had deferred; want %q kept", got, refusal)
	}
}

// The negative control: a late older fact, rejected without writing
// anything, does not make a kept newer fact stale; the newer fact's retry
// still replays and writes its epoch-start entry.
func TestALateOlderFactLeavesAKeptNewerReplayable(t *testing.T) {
	r := newRetryRig(t)
	kept := lineAt(3, 2, "r2", r.addrs[0], 1, storeID(0xcc))
	r.h.applyFact(kept) // refused (no epoch table yet), kept
	if r.h.epochStartRetryFact == nil {
		t.Fatal("the refused fact was not kept")
	}
	r.h.applyFact(lineAt(2, 1, "r2", r.addrs[0], 1, storeID(0xaa))) // late, older: rejected
	r.installTable(t)
	before := r.primary.NextLSN()
	r.h.retryEpochStart()
	if after := r.primary.NextLSN(); after != before+1 {
		t.Fatalf("next lsn %d -> %d after the kept fact's retry; want its epoch-start entry written (+1)", before, after)
	}
}

// A late older fact is refused before any write: after a newer fact set an
// ack-profile refusal and installed its peer store, an older-epoch fact
// neither clears the refusal nor reaches the replica-set install.
func TestALateOlderFactWritesNothing(t *testing.T) {
	r := newRetryRig(t)
	r.installTable(t)
	newer := lineAt(3, 1, "r2", r.addrs[0], 1, storeID(0xbb))
	newer.AckProfile = "sync-quorum" // another profile than the host's: the line is refused service
	r.h.applyFact(newer)
	refusal := r.h.AckProfileRefusal()
	if refusal == "" {
		t.Fatal("the newer fact under another ack profile set no refusal")
	}
	r.h.applyFact(lineAt(2, 1, "r2", r.addrs[0], 1, storeID(0xaa))) // late, older, the host's own profile
	if got := r.h.AckProfileRefusal(); got != refusal {
		t.Fatalf("a late older fact changed the ack-profile refusal to %q; want %q kept", got, refusal)
	}
	if got, ok := r.rv.PeerExpectedStore("r2"); !ok || got != storage.StoreIDFromBytes(storeID(0xbb)) {
		t.Fatalf("a late older fact installed expected store %x (present %v); want the newer bb..", got[:2], ok)
	}
}

// A fact deferred by local readiness is replayed only if nothing was applied
// since it was accepted: once a stream fact at the same lineage and
// generation (a replacement peer store) applies first, the replay that
// follows readiness clearing does not restore the old store.
func TestADeferredReadinessReplayIsStaleAfterANewerApply(t *testing.T) {
	r := newRetryRig(t)
	r.installTable(t)
	r.h.BlockLocalReadiness("test: recovery pending")
	r.h.applyFact(line(1, "r2", r.addrs[0], 1, storeID(0xaa))) // deferred on readiness
	r.h.readinessReplayMu.Lock()
	deferred := r.h.readinessReplayFact != nil
	r.h.readinessReplayMu.Unlock()
	if !deferred {
		t.Fatal("the fact was not deferred on readiness")
	}
	r.h.ClearLocalReadinessBlock()
	r.h.applyFact(line(1, "r2", r.addrs[0], 1, storeID(0xbb))) // the stream wins before the replay
	if got, _ := r.rv.PeerExpectedStore("r2"); got != storage.StoreIDFromBytes(storeID(0xbb)) {
		t.Fatalf("the stream fact installed %x; want bb..", got[:2])
	}
	r.publish(t) // dispatches the deferred fact
	if got, _ := r.rv.PeerExpectedStore("r2"); got != storage.StoreIDFromBytes(storeID(0xbb)) {
		t.Fatalf("the deferred replay restored expected store %x; want the newer bb.. kept", got[:2])
	}
}

// The positive control: with nothing applied since, the deferred fact is
// replayed when readiness clears and installs its store.
func TestADeferredReadinessReplayAppliesWhenCurrent(t *testing.T) {
	r := newRetryRig(t)
	r.installTable(t)
	r.h.BlockLocalReadiness("test: recovery pending")
	r.h.applyFact(line(1, "r2", r.addrs[0], 1, storeID(0xaa))) // deferred on readiness
	if _, ok := r.rv.PeerExpectedStore("r2"); ok {
		t.Fatal("a deferred fact installed its peer")
	}
	r.h.ClearLocalReadinessBlock()
	r.publish(t)
	if got, ok := r.rv.PeerExpectedStore("r2"); !ok || got != storage.StoreIDFromBytes(storeID(0xaa)) {
		t.Fatalf("the current deferred fact's replay installed %x (present %v); want aa..", got[:2], ok)
	}
}

// A kept epoch-start fact whose replay is deferred again on readiness is not
// lost: it is replayed (and writes its epoch start) once readiness clears.
func TestAKeptFactRedeferredOnReadinessIsReplayedLater(t *testing.T) {
	r := newRetryRig(t)
	r.h.applyFact(line(1, "r2", r.addrs[0], 1, storeID(0xaa))) // refused (no epoch table yet), kept
	if r.h.epochStartRetryFact == nil {
		t.Fatal("the refused fact was not kept")
	}
	r.installTable(t)
	r.h.BlockLocalReadiness("test: recovery pending")
	r.h.retryEpochStart() // deferred again
	r.h.ClearLocalReadinessBlock()
	before := r.primary.NextLSN()
	r.publish(t)
	if after := r.primary.NextLSN(); after != before+1 {
		t.Fatalf("next lsn %d -> %d after readiness cleared; want the kept fact's epoch-start entry written (+1)", before, after)
	}
}

// A lost readiness wake: an apply sees readiness blocked; before it saves
// its deferral, startup clears readiness and SetReplicationVolume drains the
// slot; if the drain could find the slot still empty, the apply would then
// save the fact and return with nothing to replay it (an unchanged stream
// need not resend). The fact must be applied once readiness is clear: its
// peer installed.
func TestAReadinessClearBetweenCheckAndDeferralIsNotLost(t *testing.T) {
	r := newRetryRig(t)
	r.installTable(t)
	r.h.BlockLocalReadiness("test: recovery pending")
	paused, release := make(chan struct{}), make(chan struct{})
	r.h.testBeforeReadinessDefer = func() {
		r.h.testBeforeReadinessDefer = nil
		close(paused)
		<-release
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.h.applyFact(line(1, "r2", r.addrs[0], 1, storeID(0xaa)))
	}()
	select {
	case <-paused:
	case <-time.After(10 * time.Second):
		t.Fatal("the apply never reached its deferral")
	}
	// Startup clears readiness and drains the slot while the apply is between
	// its readiness check and its store. The drain is not waited on before
	// the apply resumes: it may complete at once (finding the slot empty) or
	// wait for the deferral's section.
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		r.h.ClearLocalReadinessBlock()
		r.publish(t)
	}()
	select {
	case <-drained: // the drain ran to the end before the store
	case <-time.After(2 * time.Second): // the drain waits for the deferral's section
	}
	close(release)
	for name, ch := range map[string]chan struct{}{"apply": done, "drain": drained} {
		select {
		case <-ch:
		case <-time.After(10 * time.Second):
			t.Fatalf("the %s did not return", name)
		}
	}
	if got, ok := r.rv.PeerExpectedStore("r2"); !ok || got != storage.StoreIDFromBytes(storeID(0xaa)) {
		r.h.readinessReplayMu.Lock()
		parked := r.h.readinessReplayFact != nil
		r.h.readinessReplayMu.Unlock()
		t.Fatalf("readiness is clear but the fact was not applied: peer r2 store %x (present %v), fact parked in the readiness slot: %v", got[:2], ok, parked)
	}
}

// The production startup order: the host blocks readiness, the durable
// startup step clears it once storage is recovered (durable_startup.go),
// and only then is the replication volume published (SetReplicationVolume,
// which drains the readiness slot). A fact parked while readiness was
// blocked (aa) and a stream fact delivered between the clear and the
// publication (bb, applied with no replication volume: no peer installed,
// no epoch start) must still leave the volume, once replication is
// published, with the newest fact's peer installed.
func TestAStreamFactBetweenRecoveryAndReplicationIsNotLost(t *testing.T) {
	r := newRetryRig(t)
	r.installTable(t)
	r.h.replicationMu.Lock()
	r.h.replication = nil // not yet published
	r.h.replicationMu.Unlock()
	r.h.BlockLocalReadiness("test: storage recovery pending")  // as the binary does at start with a durable root,
	r.h.AwaitReplicationPublication()                          // with admission waiting for the publication
	r.h.applyFact(line(1, "r2", r.addrs[0], 1, storeID(0xaa))) // parked on readiness
	r.h.ClearLocalReadinessBlock()                             // the durable startup step: storage recovered
	r.h.applyFact(line(1, "r2", r.addrs[0], 1, storeID(0xbb))) // the stream, before replication is published
	r.publish(t)                                               // publication; drains the readiness slot
	if got, ok := r.rv.PeerExpectedStore("r2"); !ok || got != storage.StoreIDFromBytes(storeID(0xbb)) {
		t.Fatalf("after replication was published, peer r2 store %x (present %v); want the newest fact's bb.. installed", got[:2], ok)
	}
}

// The control: once replication is published (and readiness clear), a fact
// installs at once; the publication gate does not hold it.
func TestAFactAfterReplicationPublicationInstalls(t *testing.T) {
	r := newRetryRig(t)
	r.installTable(t)
	r.h.replicationMu.Lock()
	r.h.replication = nil
	r.h.replicationMu.Unlock()
	r.h.BlockLocalReadiness("test: storage recovery pending")
	r.h.AwaitReplicationPublication()
	r.h.ClearLocalReadinessBlock()
	if blocked, reason := r.h.localReadinessBlock(); !blocked || reason != "awaiting replication publication" {
		t.Fatalf("before the publication readiness is blocked=%v (%q); want blocked awaiting the publication", blocked, reason)
	}
	r.publish(t)
	r.h.applyFact(line(1, "r2", r.addrs[0], 1, storeID(0xbb)))
	if got, ok := r.rv.PeerExpectedStore("r2"); !ok || got != storage.StoreIDFromBytes(storeID(0xbb)) {
		t.Fatalf("a fact after the publication installed %x (present %v); want bb..", got[:2], ok)
	}
}

// A primary fact parked until the replication volume is published is
// replayed at the publication, so the volume must be configured before it:
// with the dual-lane executor factory, the epoch table and the self fence
// installed first, the replayed fact's peer is built by the factory.
func TestAParkedFactReplayedAtPublicationUsesTheConfiguredFactory(t *testing.T) {
	r := newRetryRig(t)
	r.h.replicationMu.Lock()
	r.h.replication = nil // not yet published
	r.h.replicationMu.Unlock()
	r.h.BlockLocalReadiness("test: storage recovery pending")
	r.h.AwaitReplicationPublication()
	r.h.applyFact(line(1, "r2", r.addrs[0], 1, storeID(0xaa))) // parked
	r.h.ClearLocalReadinessBlock()                             // storage recovered
	var built atomic.Int32
	r.rv.SetDualLaneExecutorFactory(func(s storage.LogicalStorage, addr, _ string) *transport.BlockExecutor {
		built.Add(1)
		return transport.NewBlockExecutor(s, addr)
	})
	r.installTable(t) // the epoch table
	before := r.primary.NextLSN()
	r.publish(t) // the publication replays the parked fact
	if got, ok := r.rv.PeerExpectedStore("r2"); !ok || got != storage.StoreIDFromBytes(storeID(0xaa)) {
		t.Fatalf("the parked fact's peer r2 store %x (present %v) after the publication; want aa..", got[:2], ok)
	}
	if n := built.Load(); n != 1 {
		t.Fatalf("the configured factory built %d executors for the replayed fact; want 1 (its peer r2)", n)
	}
	if after := r.primary.NextLSN(); after != before+1 {
		t.Fatalf("next lsn %d -> %d at the publication; want the epoch-start entry written against the installed table (+1)", before, after)
	}
}

// The publication is refused, with an error and nothing published, while
// the replication volume is incomplete: no executor choice, no epoch table,
// or no self fence on the host. A parked fact stays parked.
func TestAnIncompleteReplicationVolumeIsNotPublished(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare func(t *testing.T, r *retryRig, rv *replication.ReplicationVolume)
		want    string
	}{
		{"no executor choice", func(t *testing.T, r *retryRig, rv *replication.ReplicationVolume) {
			table, err := transport.LoadEpochTable("", "v1")
			if err != nil {
				t.Fatal(err)
			}
			rv.SetEpochTable(table)
		}, "executor factory not installed"},
		{"no epoch table", func(t *testing.T, r *retryRig, rv *replication.ReplicationVolume) {
			rv.UseLegacyExecutors()
		}, "epoch table not installed"},
		{"no self fence", func(t *testing.T, r *retryRig, rv *replication.ReplicationVolume) {
			rv.UseLegacyExecutors()
			table, err := transport.LoadEpochTable("", "v1")
			if err != nil {
				t.Fatal(err)
			}
			rv.SetEpochTable(table)
			if err := r.h.SetSelfFence(nil); err != nil {
				t.Fatal(err)
			}
		}, "self fence not installed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRetryRig(t)
			r.h.replicationMu.Lock()
			r.h.replication = nil
			r.h.replicationMu.Unlock()
			r.h.BlockLocalReadiness("test: storage recovery pending")
			r.h.AwaitReplicationPublication()
			r.h.applyFact(line(1, "r2", r.addrs[0], 1, storeID(0xaa))) // parked
			r.h.ClearLocalReadinessBlock()
			rv := replication.NewReplicationVolume("v1", r.primary)
			t.Cleanup(func() { _ = rv.Close() })
			tc.prepare(t, r, rv)
			err := r.h.SetReplicationVolume(rv)
			if !errors.Is(err, replication.ErrNotConfigured) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("SetReplicationVolume = %v; want ErrNotConfigured naming %q", err, tc.want)
			}
			r.h.replicationMu.Lock()
			published := r.h.replication != nil
			r.h.replicationMu.Unlock()
			r.h.readinessReplayMu.Lock()
			parked := r.h.readinessReplayFact != nil
			r.h.readinessReplayMu.Unlock()
			if published || !parked {
				t.Fatalf("after the refusal: published %v, fact parked %v; want nothing published and the fact parked", published, parked)
			}
		})
	}
}

// publishConfigured configures rv as the binary does before publishing it
// (legacy executors, the epoch table, a self fence on h) and publishes it.
func publishConfigured(t *testing.T, h *Host, rv *replication.ReplicationVolume) {
	t.Helper()
	rv.UseLegacyExecutors()
	table, err := transport.LoadEpochTable("", "v1")
	if err != nil {
		t.Fatal(err)
	}
	rv.SetEpochTable(table)
	h.selfFenceMu.Lock()
	fenced := h.selfFence != nil
	h.selfFenceMu.Unlock()
	if !fenced {
		if err := h.SetSelfFence(roleListener{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.SetReplicationVolume(rv); err != nil {
		t.Fatal(err)
	}
}

// A kept fact whose retry fires after Close writes nothing: the host only
// borrowed its store, which its owner may hand on once Close returns.
func TestAKeptFactRetryAfterCloseWritesNothing(t *testing.T) {
	r := newRetryRig(t)
	r.h.applyFact(line(1, "r2", r.addrs[0], 1, storeID(0xaa))) // refused (no epoch table yet), kept
	if r.h.epochStartRetryFact == nil {
		t.Fatal("the refused fact was not kept")
	}
	r.installTable(t) // a retry would now succeed
	if err := r.h.Close(); err != nil {
		t.Fatal(err)
	}
	before := r.primary.NextLSN()
	peersBefore := len(r.rv.PeerStatuses())
	r.h.retryEpochStart() // the retry timer firing after Close
	if after := r.primary.NextLSN(); after != before {
		t.Fatalf("next lsn %d -> %d: a retry after Close wrote to the borrowed store", before, after)
	}
	if got := len(r.rv.PeerStatuses()); got != peersBefore {
		t.Fatalf("a retry after Close changed the replica set (%d -> %d peers)", peersBefore, got)
	}
	r.h.epochStartRetryMu.Lock()
	timer := r.h.epochStartRetryTimer
	r.h.epochStartRetryMu.Unlock()
	if timer != nil && timer.Stop() {
		t.Fatal("Close left the epoch-start retry timer armed")
	}
}
