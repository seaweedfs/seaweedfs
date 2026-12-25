package volume_move

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/idx"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	srcAddr = pb.ServerAddress("src:8080")
	dstAddr = pb.ServerAddress("dst:8080")
)

func volumeStatus(datSize, idxSize, fileCount uint64) *volume_server_pb.ReadVolumeFileStatusResponse {
	return &volume_server_pb.ReadVolumeFileStatusResponse{
		DatFileSize: datSize,
		IdxFileSize: idxSize,
		FileCount:   fileCount,
	}
}

func TestSameServer(t *testing.T) {
	if !SameServer("node:8080", "node:8080.18080") {
		t.Error("one server written with and without an explicit grpc port compared unequal")
	}
	// Test harnesses run several servers on HTTP port 0 with distinct grpc
	// ports; the grpc endpoint is the server's identity.
	if SameServer("127.0.0.1:0.36825", "127.0.0.1:0.38609") {
		t.Error("two servers sharing a degenerate HTTP address compared equal")
	}
	// Malformed addresses (an unvalidated -source/-target flag) must compare
	// without touching the fatal ToGrpcAddress parser.
	if !SameServer("node:abc", "node:abc") {
		t.Error("identical malformed addresses compared unequal")
	}
	if SameServer("node:abc", "node:8080") {
		t.Error("malformed and well-formed addresses compared equal")
	}
	if SameServer("", "node:8080") {
		t.Error("empty and well-formed addresses compared equal")
	}
}

func TestCheckDialable(t *testing.T) {
	// Rejected: the class the fatal parser aborts on, plus dotted forms with
	// a non-numeric component — those canonicalize differently across dial
	// paths ("node:8080.bad" dials as node:bad on one and node:18080 on the
	// other, silently aliasing another server).
	for _, addr := range []pb.ServerAddress{"node:abc", "host.domain.com:x8080", "[::1]:abc",
		"node:8080.bad", "node:bad.8080", "node:.bad", "node:8080."} {
		if err := checkDialable(addr); err == nil {
			t.Errorf("%q accepted although it is unsafe to dial", addr)
		}
	}
	// Accepted: normalized cleanly, or handed to the dialer untouched where
	// a bad address fails as an ordinary error.
	for _, addr := range []pb.ServerAddress{"node:8080", "node:8080.18080", "127.0.0.1:0.36825", "", "node", "node:"} {
		if err := checkDialable(addr); err != nil {
			t.Errorf("%q rejected: %v", addr, err)
		}
	}
}

func TestEmbeddedSourceAddressValidated(t *testing.T) {
	// The target dials the source embedded in copy/tail requests through the
	// same fatal parser; the client must reject a malformed source before
	// issuing any RPC.
	bad := pb.ServerAddress("node:abc")

	ops := map[string]func(m *Mover) error{
		"ReplicateVolume": func(m *Mover) error {
			return m.ReplicateVolume(context.Background(), 7, bad, dstAddr, "", 0, nil)
		},
		"TailVolume": func(m *Mover) error {
			return m.TailVolume(context.Background(), 7, bad, dstAddr, 0, time.Second)
		},
		"CopyAndMountEcShards": func(m *Mover) error {
			return m.CopyAndMountEcShards(context.Background(), 7, "c1", []erasure_coding.ShardId{3}, bad, dstAddr, 0, "", 0, nil)
		},
		"MoveEcShards": func(m *Mover) error {
			move := ecMove(3)
			move.Source = bad
			return m.MoveEcShards(context.Background(), move, EcMoveOptions{})
		},
	}
	for name, op := range ops {
		cluster := newFakeCluster()
		err := op(cluster.mover())
		if err == nil || !strings.Contains(err.Error(), "invalid volume server address") {
			t.Errorf("%s: expected invalid-address error, got: %v", name, err)
		}
		if len(cluster.callList()) != 0 {
			t.Errorf("%s: RPCs issued with a malformed embedded source: %v", name, cluster.callList())
		}
	}
}

func TestNewMoverRejectsMalformedAddressWithoutDialing(t *testing.T) {
	// The production dial path must fail the move, not the process, when a
	// caller passes an unvalidated malformed address.
	mover := NewMover(grpc.WithTransportCredentials(insecure.NewCredentials()))
	err := mover.LiveMoveVolume(context.Background(), 7, "node:abc", "node:8080", VolumeMoveOptions{})
	if err == nil || !strings.Contains(err.Error(), "invalid volume server address") {
		t.Fatalf("expected invalid-address error, got: %v", err)
	}
}

func assertCalls(t *testing.T, got, want []string) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("RPC sequence mismatch:\n got:  %v\n want: %v", got, want)
	}
}

func TestLiveMoveVolumeSequence(t *testing.T) {
	cluster := newFakeCluster()
	cluster.lastAppendAtNs = 12345
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(1000, 100, 10)

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{
		DiskType:        "ssd",
		IoBytePerSecond: 42,
	})
	if err != nil {
		t.Fatalf("LiveMoveVolume: %v", err)
	}

	// The source status read that verifies must come after the tail: a write
	// in flight when the source was frozen can land after an earlier read, and
	// verifying against that stale snapshot would miss a missed tail. The one
	// before the copy records the compaction revision the copy starts from.
	// The first target status read probes whether the target already held the
	// volume, so a failed copy never cleans up someone else's replica.
	assertCalls(t, cluster.callList(), []string{
		"src:8080 VolumeStatus",
		"src:8080 VolumeMarkReadonly",
		"dst:8080 ReadVolumeFileStatus",
		"src:8080 ReadVolumeFileStatus",
		"dst:8080 VolumeCopy",
		"dst:8080 VolumeMarkWritable",
		"dst:8080 VolumeTailReceiver",
		"src:8080 ReadVolumeFileStatus",
		"dst:8080 ReadVolumeFileStatus",
		"src:8080 VolumeDelete",
	})

	// The freeze survives a reload of the source; the copy inherits it, so the
	// target is reopened before the tail writes to it.
	if !cluster.readonlyReqs[0].Persist {
		t.Errorf("freeze of a writable source not persisted: %+v", cluster.readonlyReqs[0])
	}

	copyReq := cluster.copyReqs[0]
	if copyReq.DiskType != "ssd" || copyReq.IoBytePerSecond != 42 || copyReq.SourceDataNode != string(srcAddr) {
		t.Errorf("copy request not propagated: %+v", copyReq)
	}
	deleteReq := cluster.deleteReqs[0]
	if deleteReq.OnlyEmpty || !deleteReq.KeepRemoteData {
		t.Errorf("source delete must keep remote data and not be only-empty: %+v", deleteReq)
	}
}

func TestLiveMoveVolumeVerifyMismatchKeepsSource(t *testing.T) {
	cluster := newFakeCluster()
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(900, 100, 10)

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err == nil || !strings.Contains(err.Error(), "behind the source") {
		t.Fatalf("expected target-behind error, got: %v", err)
	}

	calls := cluster.callList()
	for _, call := range calls {
		if call == "src:8080 VolumeDelete" {
			t.Fatalf("source deleted despite verification failure: %v", calls)
		}
	}
	// The incomplete target copy is removed so the restored source stays the
	// only replica, then the source is made writable again.
	if fmt.Sprint(calls[len(calls)-2:]) != fmt.Sprint([]string{"dst:8080 VolumeDelete", "src:8080 VolumeMarkWritable"}) {
		t.Fatalf("expected target cleanup then source restore, got: %v", calls)
	}
}

func TestLiveMoveVolumeAbortKeepsSourceReadonlyWhenTargetCleanupFails(t *testing.T) {
	// Restoring the source while the stale target stays mounted risks
	// divergent replicas; the source stays readonly until a re-run recovers.
	cluster := newFakeCluster()
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(900, 100, 10)
	cluster.errs["dst:8080 VolumeDelete"] = errors.New("target unreachable")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err == nil {
		t.Fatal("expected verification failure")
	}
	if !errors.Is(err, ErrSourceKeptReadonly) {
		t.Fatalf("error does not mark the source as deliberately kept readonly: %v", err)
	}

	for _, call := range cluster.callList() {
		if call == "src:8080 VolumeMarkWritable" {
			t.Fatalf("source made writable with the stale target still mounted: %v", cluster.callList())
		}
	}
}

func TestLiveMoveVolumeAlreadyReadonlyStaysReadonly(t *testing.T) {
	cluster := newFakeCluster()
	cluster.readonly[string(srcAddr)] = true
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.errs["dst:8080 VolumeCopy"] = errors.New("copy failed")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err == nil {
		t.Fatal("expected copy failure")
	}

	// The hard mark is issued even for a readonly-reporting volume: that
	// status also covers low-disk and readonly-but-can-delete states, which
	// still accept needle deletes.
	marked := false
	for _, call := range cluster.callList() {
		if call == "src:8080 VolumeMarkReadonly" {
			marked = true
		}
		// A volume that was readonly before the move (e.g. full) must stay so.
		if call == "src:8080 VolumeMarkWritable" {
			t.Fatal("made an already-readonly volume writable after a failed move")
		}
	}
	if !marked {
		t.Fatalf("readonly-reporting source not hard-frozen: %v", cluster.callList())
	}
}

func TestLiveMoveVolumePreFrozenAbortCleansTarget(t *testing.T) {
	// tiering.run freezes replicas itself and thaws them after a failed move,
	// so even a move that did not do the freezing must remove its target copy
	// on abort — a stale mounted target plus a thawed source is divergence.
	cluster := newFakeCluster()
	cluster.readonly[string(srcAddr)] = true
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(900, 100, 10)
	cluster.statusFailures[string(dstAddr)] = 1 // no volume on the target before the copy

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err == nil {
		t.Fatal("expected verification failure")
	}

	cleaned := false
	for _, call := range cluster.callList() {
		if call == "dst:8080 VolumeDelete" {
			cleaned = true
		}
		if call == "src:8080 VolumeMarkWritable" {
			t.Fatalf("thawed a source this move did not freeze: %v", cluster.callList())
		}
	}
	if !cleaned {
		t.Fatalf("incomplete target copy not cleaned up: %v", cluster.callList())
	}
}

func TestLiveMoveVolumeCopyErrorCleansMountedTarget(t *testing.T) {
	// The server can finish the copy and mount the target even when the client
	// loses the stream; the abort probes the target and cleans up the copy.
	cluster := newFakeCluster()
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(1000, 100, 10)
	cluster.statusFailures[string(dstAddr)] = 1 // no volume on the target before the copy
	cluster.errs["dst:8080 VolumeCopy"] = errors.New("stream lost")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err == nil {
		t.Fatal("expected copy failure")
	}

	calls := cluster.callList()
	if fmt.Sprint(calls[len(calls)-2:]) != fmt.Sprint([]string{"dst:8080 VolumeDelete", "src:8080 VolumeMarkWritable"}) {
		t.Fatalf("expected target cleanup then source restore, got: %v", calls)
	}
}

func TestLiveMoveVolumeCopyErrorUnknownTargetKeepsSourceReadonly(t *testing.T) {
	// The pre-copy probe failed at the transport level, so whether the target
	// held a replica before the move is unknown; the failed copy may still
	// have mounted a complete copy there (the server can finish after the
	// client loses the stream). Deleting it risks a healthy pre-existing
	// replica, and reopening the source beside it risks two writable replicas
	// taking divergent writes — so the source stays readonly.
	cluster := newFakeCluster()
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(1000, 100, 10)
	cluster.statusFailures[string(dstAddr)] = 1
	cluster.statusFailureErr = status.Error(codes.Unavailable, "connection refused")
	cluster.errs["dst:8080 VolumeCopy"] = errors.New("stream lost")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err == nil || !errors.Is(err, ErrSourceKeptReadonly) {
		t.Fatalf("expected kept-readonly failure, got: %v", err)
	}

	calls := cluster.callList()
	for _, call := range calls {
		if call == "dst:8080 VolumeDelete" {
			t.Fatalf("deleted the target with its prior state unknown: %v", calls)
		}
		if call == "src:8080 VolumeMarkWritable" {
			t.Fatalf("reopened the source beside a possibly-mounted copy: %v", calls)
		}
	}
}

func TestLiveMoveVolumeCopyErrorLeavesPreexistingTarget(t *testing.T) {
	// A target that held the volume before the move is someone else's replica;
	// a failed copy must not delete it.
	cluster := newFakeCluster()
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(1000, 100, 10)
	cluster.errs["dst:8080 VolumeCopy"] = errors.New("copy failed")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err == nil || !errors.Is(err, ErrSourceKeptReadonly) {
		t.Fatalf("expected kept-readonly failure, got: %v", err)
	}

	calls := cluster.callList()
	for _, call := range calls {
		if call == "dst:8080 VolumeDelete" {
			t.Fatalf("deleted a pre-existing target replica after a failed copy: %v", calls)
		}
		if call == "src:8080 VolumeMarkWritable" {
			t.Fatalf("reopened the source with a copy of unprovable origin on the target: %v", calls)
		}
	}
}

func TestLiveMoveVolumeTailErrorAborts(t *testing.T) {
	cluster := newFakeCluster()
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(1000, 100, 10)
	cluster.errs["dst:8080 VolumeTailReceiver"] = errors.New("tail failed")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err == nil || !strings.Contains(err.Error(), "tail volume") {
		t.Fatalf("expected tail error, got: %v", err)
	}

	calls := cluster.callList()
	for _, call := range calls {
		if call == "src:8080 VolumeDelete" {
			t.Fatalf("source deleted despite tail failure: %v", calls)
		}
	}
	if fmt.Sprint(calls[len(calls)-2:]) != fmt.Sprint([]string{"dst:8080 VolumeDelete", "src:8080 VolumeMarkWritable"}) {
		t.Fatalf("expected target cleanup then source restore, got: %v", calls)
	}
}

// callIndex returns the position of call in calls, or -1.
func callIndex(calls []string, call string) int {
	for i, c := range calls {
		if c == call {
			return i
		}
	}
	return -1
}

// onDisk sets the disk type a status reports.
func onDisk(diskType string, s *volume_server_pb.ReadVolumeFileStatusResponse) *volume_server_pb.ReadVolumeFileStatusResponse {
	s.DiskType = diskType
	return s
}

// idxEntry is one .idx row; a size of types.TombstoneFileSize marks a delete.
type idxEntry struct {
	key    uint64
	offset int64
	size   int32
}

func idxBytes(entries ...idxEntry) []byte {
	var b []byte
	for _, e := range entries {
		b = append(b, needle_map.ToBytes(types.NeedleId(e.key), types.ToOffset(e.offset), types.Size(e.size))...)
	}
	return b
}

// baseIndex is what both copies hold after the copy step.
var baseIndex = []idxEntry{{1, 8, 100}, {2, 136, 100}, {3, 264, 100}}

func withEntries(entries ...idxEntry) []byte {
	return idxBytes(append(append([]idxEntry{}, baseIndex...), entries...)...)
}

// copyOnAnotherDisk sets up a move to ssd whose tail fails after the copy, the
// source and the copy holding the given indexes.
func copyOnAnotherDisk(sourceIndex, copyIndex []byte) *fakeCluster {
	cluster := newFakeCluster()
	cluster.status[string(srcAddr)] = indexStatus(sourceIndex)
	cluster.status[string(dstAddr)] = onDisk("ssd", indexStatus(copyIndex))
	cluster.statusFailures[string(dstAddr)] = 1 // no volume on the target before the copy
	cluster.errs["dst:8080 VolumeTailReceiver"] = errors.New("tail failed")
	cluster.index[string(srcAddr)] = sourceIndex
	if copyIndex != nil {
		cluster.index[string(dstAddr)] = copyIndex
	}
	return cluster
}

// indexStatus reports the .idx size and file count an index gives: every row
// appends to .idx, and every row but a delete counts as a file.
func indexStatus(index []byte) *volume_server_pb.ReadVolumeFileStatusResponse {
	var files uint64
	for i := 0; i+types.NeedleMapEntrySize <= len(index); i += types.NeedleMapEntrySize {
		_, _, size := idx.IdxFileEntry(index[i : i+types.NeedleMapEntrySize])
		if !size.IsDeleted() {
			files++
		}
	}
	return volumeStatus(1000, uint64(len(index)), files)
}

// setNeedleMeta gives a needle's ReadNeedleMeta answer on server.
func (c *fakeCluster) setNeedleMeta(server pb.ServerAddress, key uint64, meta *volume_server_pb.ReadNeedleMetaResponse) {
	if c.needleMeta[string(server)] == nil {
		c.needleMeta[string(server)] = make(map[uint64]*volume_server_pb.ReadNeedleMetaResponse)
	}
	c.needleMeta[string(server)][key] = meta
}

func TestLiveMoveVolumeAbortKeepsACopyOnAnotherDiskThatHoldsANeedleTheSourceLacks(t *testing.T) {
	// A copy on another disk type sits in a volume layout of its own, and the
	// master can hand it writes before it marks the duplicate readonly.
	// Deleting it on abort would lose them.
	cases := map[string]struct {
		cluster *fakeCluster
		why     string
	}{
		"took a write": {copyOnAnotherDisk(withEntries(), withEntries(idxEntry{9, 392, 100})), "which the source does not"},
		"lacks a source write and took one of its own": {
			copyOnAnotherDisk(withEntries(idxEntry{4, 392, 100}), withEntries(idxEntry{9, 392, 100})), "which the source does not"},
		"rewrote a needle at another size": {copyOnAnotherDisk(withEntries(), withEntries(idxEntry{2, 392, 120})), "with 120 bytes"},
		"rewrote a needle at the same size": func() struct {
			cluster *fakeCluster
			why     string
		} {
			cluster := copyOnAnotherDisk(withEntries(), withEntries(idxEntry{2, 392, 100}))
			cluster.setNeedleMeta(srcAddr, 2, &volume_server_pb.ReadNeedleMetaResponse{Cookie: 7, Crc: 1})
			cluster.setNeedleMeta(dstAddr, 2, &volume_server_pb.ReadNeedleMetaResponse{Cookie: 7, Crc: 2})
			return struct {
				cluster *fakeCluster
				why     string
			}{cluster, "rewritten since"}
		}(),
		"refreshed a needle's TTL": func() struct {
			cluster *fakeCluster
			why     string
		} {
			cluster := copyOnAnotherDisk(withEntries(), withEntries(idxEntry{2, 392, 100}))
			cluster.setNeedleMeta(srcAddr, 2, &volume_server_pb.ReadNeedleMetaResponse{Cookie: 7, Crc: 1, LastModified: 1000, Ttl: "3d"})
			cluster.setNeedleMeta(dstAddr, 2, &volume_server_pb.ReadNeedleMetaResponse{Cookie: 7, Crc: 1, LastModified: 2000, Ttl: "3d"})
			return struct {
				cluster *fakeCluster
				why     string
			}{cluster, "rewritten since"}
		}(),
		"compacted apart": func() struct {
			cluster *fakeCluster
			why     string
		} {
			cluster := copyOnAnotherDisk(withEntries(), withEntries())
			cluster.status[string(dstAddr)].CompactionRevision = 1
			return struct {
				cluster *fakeCluster
				why     string
			}{cluster, "compacted since the copy began"}
		}(),
		"index unreadable": {copyOnAnotherDisk(withEntries(), nil), "read the index"},
		"source index unreadable": func() struct {
			cluster *fakeCluster
			why     string
		} {
			cluster := copyOnAnotherDisk(withEntries(), withEntries())
			delete(cluster.index, string(srcAddr))
			return struct {
				cluster *fakeCluster
				why     string
			}{cluster, "read the index of volume 7 on src:8080"}
		}(),
		// Only a delete in flight at the freeze can reach a frozen source; the
		// check cannot tell it from a write the copy took, so it keeps both.
		"the source deleted a needle the copy holds": {
			copyOnAnotherDisk(withEntries(idxEntry{2, 392, int32(types.TombstoneFileSize)}), withEntries()), "which the source does not"},
		"compacted on both sides since the copy began": func() struct {
			cluster *fakeCluster
			why     string
		} {
			cluster := copyOnAnotherDisk(withEntries(), withEntries())
			atCopy := indexStatus(withEntries())
			cluster.statusSeq[string(srcAddr)] = []*volume_server_pb.ReadVolumeFileStatusResponse{atCopy}
			cluster.status[string(srcAddr)].CompactionRevision = 1
			cluster.status[string(dstAddr)].CompactionRevision = 1
			cluster.indexRevision[string(srcAddr)] = 1
			cluster.indexRevision[string(dstAddr)] = 1
			return struct {
				cluster *fakeCluster
				why     string
			}{cluster, "compacted since the copy began"}
		}(),
		"index ends in a partial row": {copyOnAnotherDisk(withEntries(), append(withEntries(), 1, 2, 3, 4, 5)), "not whole"},
		"compacted before its index was read": func() struct {
			cluster *fakeCluster
			why     string
		} {
			cluster := copyOnAnotherDisk(withEntries(), withEntries())
			cluster.indexRevision[string(dstAddr)] = 1
			return struct {
				cluster *fakeCluster
				why     string
			}{cluster, "is compacted"}
		}(),
		"compacted while it was checked": func() struct {
			cluster *fakeCluster
			why     string
		} {
			cluster := copyOnAnotherDisk(withEntries(), withEntries())
			compacted := onDisk("ssd", indexStatus(withEntries()))
			compacted.CompactionRevision = 1
			// The rollback reads the copy's status twice before the check
			// and once after it.
			cluster.statusSeq[string(dstAddr)] = []*volume_server_pb.ReadVolumeFileStatusResponse{
				cluster.status[string(dstAddr)], cluster.status[string(dstAddr)], compacted,
			}
			return struct {
				cluster *fakeCluster
				why     string
			}{cluster, "compacted while the copy was checked"}
		}(),
		"needle unreadable": {copyOnAnotherDisk(withEntries(idxEntry{4, 392, 100}),
			withEntries(idxEntry{2, 392, int32(types.TombstoneFileSize)}, idxEntry{4, 424, 100})), "read needle 4"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cluster := tc.cluster
			err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{DiskType: "ssd"})
			if !errors.Is(err, ErrSourceKeptReadonly) || !strings.Contains(err.Error(), tc.why) {
				t.Fatalf("expected both copies kept (%s), got: %v", tc.why, err)
			}
			calls := cluster.callList()
			if callIndex(calls, "dst:8080 VolumeDelete") >= 0 {
				t.Fatalf("deleted a copy that may hold writes the source lacks: %v", calls)
			}
			if callIndex(calls, "src:8080 VolumeMarkWritable") >= 0 {
				t.Fatalf("reopened the source beside the kept copy: %v", calls)
			}
			if callIndex(calls, "dst:8080 VolumeMarkReadonly") < 0 {
				t.Fatalf("left the copy writable: %v", calls)
			}
			// The copy's freeze, then the source's: both persisted.
			if n := len(cluster.readonlyReqs); n < 3 || !cluster.readonlyReqs[n-2].Persist || !cluster.readonlyReqs[n-1].Persist || calls[len(calls)-1] != "src:8080 VolumeMarkReadonly" {
				t.Errorf("both copies' freezes must be persisted, the source's last: %v %+v", calls, cluster.readonlyReqs)
			}
		})
	}
}

func TestLiveMoveVolumeAbortKeepsACopyOnAnotherDiskWithoutACopyRevision(t *testing.T) {
	// A move given no disk type records no revision, since its copy keeps the
	// source's disk type; a copy that reports another one anyway is kept.
	cluster := copyOnAnotherDisk(withEntries(), withEntries())

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if !errors.Is(err, ErrSourceKeptReadonly) || !strings.Contains(err.Error(), "no compaction revision") {
		t.Fatalf("expected both copies kept, got: %v", err)
	}
	calls := cluster.callList()
	if callIndex(calls, "src:8080 ReadVolumeFileStatus") < callIndex(calls, "dst:8080 VolumeCopy") {
		t.Fatalf("read the source status before a copy that keeps its disk type: %v", calls)
	}
}

func TestLiveMoveVolumeAbortDeletesACopyOnAnotherDiskThatHoldsOnlySourceNeedles(t *testing.T) {
	tombstone := int32(types.TombstoneFileSize)
	cases := map[string]struct {
		cluster *fakeCluster
		// deletes are the needles the source must take before the copy goes.
		deletes []uint64
	}{
		"matches": {copyOnAnotherDisk(withEntries(), withEntries()), nil},
		// The source takes the delete only the copy took.
		"took a delete": {copyOnAnotherDisk(withEntries(), withEntries(idxEntry{2, 392, tombstone})), []uint64{2}},
		// The source keeps what the tail did not deliver.
		"the tail missed a source write": {copyOnAnotherDisk(withEntries(idxEntry{4, 392, 100}), withEntries()), nil},
		// The tail delivered a source write behind a delete the copy took, so
		// the two hold it at different offsets.
		"took a delete, then the tail": func() struct {
			cluster *fakeCluster
			deletes []uint64
		} {
			cluster := copyOnAnotherDisk(withEntries(idxEntry{4, 392, 100}),
				withEntries(idxEntry{2, 392, tombstone}, idxEntry{4, 424, 100}))
			cluster.setNeedleMeta(srcAddr, 4, &volume_server_pb.ReadNeedleMetaResponse{Cookie: 5, Crc: 9})
			cluster.setNeedleMeta(dstAddr, 4, &volume_server_pb.ReadNeedleMetaResponse{Cookie: 5, Crc: 9})
			return struct {
				cluster *fakeCluster
				deletes []uint64
			}{cluster, []uint64{2}}
		}(),
		// A remote-tiered volume writes its tombstones at offset zero.
		"took a delete on a remote-tiered volume": {copyOnAnotherDisk(withEntries(), withEntries(idxEntry{2, 0, tombstone})), []uint64{2}},
		// A tombstone for a needle the source does not hold live is no delete
		// for the source to take.
		"deleted a needle the source lacks too": {
			copyOnAnotherDisk(withEntries(idxEntry{2, 392, tombstone}), withEntries(idxEntry{2, 392, tombstone})), nil},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cluster := tc.cluster
			err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{DiskType: "ssd"})
			if err == nil || errors.Is(err, ErrSourceKeptReadonly) {
				t.Fatalf("expected a plain abort, got: %v", err)
			}
			calls := cluster.callList()
			frozen, deleted := callIndex(calls, "dst:8080 VolumeMarkReadonly"), callIndex(calls, "dst:8080 VolumeDelete")
			if frozen < 0 || deleted < frozen {
				t.Fatalf("expected the copy frozen before it is checked and deleted: %v", calls)
			}
			if fmt.Sprint(calls[len(calls)-2:]) != fmt.Sprint([]string{"dst:8080 VolumeDelete", "src:8080 VolumeMarkWritable"}) {
				t.Fatalf("expected target cleanup then source restore, got: %v", calls)
			}
			reqs := cluster.batchDeleteReqs[string(srcAddr)]
			if len(tc.deletes) == 0 {
				if len(reqs) != 0 {
					t.Fatalf("deleted on the source with nothing to take: %+v", reqs)
				}
				return
			}
			var want []string
			for _, key := range tc.deletes {
				want = append(want, needle.NewFileId(7, key, 0).String())
			}
			if len(reqs) != 1 || fmt.Sprint(reqs[0].FileIds) != fmt.Sprint(want) || !reqs[0].SkipCookieCheck || !reqs[0].Fsync {
				t.Fatalf("expected the source to take deletes %v, got %+v", want, reqs)
			}
			if batch := callIndex(calls, "src:8080 BatchDelete"); batch > deleted {
				t.Fatalf("dropped the copy before the source took its deletes: %v", calls)
			}
			// The source takes the deletes under a persisted canDelete mark
			// and is frozen strictly again before the copy goes.
			n := len(cluster.readonlyReqs)
			if relax, freeze := cluster.readonlyReqs[n-2], cluster.readonlyReqs[n-1]; !relax.CanDelete || !relax.Persist || freeze.CanDelete || !freeze.Persist {
				t.Errorf("expected a persisted canDelete mark, then a persisted strict one: %+v", cluster.readonlyReqs)
			}
			lastSourceMark := -1
			for i, call := range calls {
				if call == "src:8080 VolumeMarkReadonly" {
					lastSourceMark = i
				}
			}
			if lastSourceMark > deleted {
				t.Fatalf("froze the source again only after the copy went: %v", calls)
			}
		})
	}
}

func TestLiveMoveVolumeAbortKeepsACopyWhoseDeletesTheSourceRefuses(t *testing.T) {
	for name, refuse := range map[string]func(*fakeCluster){
		"the batch fails":     func(c *fakeCluster) { c.errs["src:8080 BatchDelete"] = errors.New("source unreachable") },
		"a delete is refused": func(c *fakeCluster) { c.batchDeleteStatus[string(srcAddr)] = http.StatusInternalServerError },
		// The needle is live on the frozen source, so a delete that changed
		// nothing did not land.
		"a delete changes nothing": func(c *fakeCluster) { c.batchDeleteStatus[string(srcAddr)] = http.StatusNotModified },
	} {
		t.Run(name, func(t *testing.T) {
			cluster := copyOnAnotherDisk(withEntries(), withEntries(idxEntry{2, 392, int32(types.TombstoneFileSize)}))
			refuse(cluster)
			err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{DiskType: "ssd"})
			if !errors.Is(err, ErrSourceKeptReadonly) || !strings.Contains(err.Error(), "apply the copy's") {
				t.Fatalf("expected both copies kept, got: %v", err)
			}
			if callIndex(cluster.callList(), "dst:8080 VolumeDelete") >= 0 {
				t.Fatalf("dropped a copy whose deletes the source did not take: %v", cluster.callList())
			}
			// Kept with the copy, the source is frozen strictly again.
			if last := cluster.readonlyReqs[len(cluster.readonlyReqs)-1]; last.CanDelete || !last.Persist {
				t.Errorf("the kept source is not frozen strictly: %+v", cluster.readonlyReqs)
			}
		})
	}
}

func TestLiveMoveVolumeAbortKeepsACopyItCannotDeleteBesideAStrictlyFrozenSource(t *testing.T) {
	// The source took the copy's deletes, then the copy cannot be deleted:
	// the source must not keep taking deletes the kept copy lacks.
	cluster := copyOnAnotherDisk(withEntries(), withEntries(idxEntry{2, 392, int32(types.TombstoneFileSize)}))
	cluster.errs["dst:8080 VolumeDelete"] = errors.New("target unreachable")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{DiskType: "ssd"})
	if !errors.Is(err, ErrSourceKeptReadonly) {
		t.Fatalf("expected both copies kept, got: %v", err)
	}
	if len(cluster.batchDeleteReqs[string(srcAddr)]) != 1 {
		t.Fatalf("expected the source to take the copy's delete first: %+v", cluster.batchDeleteReqs)
	}
	if last := cluster.readonlyReqs[len(cluster.readonlyReqs)-1]; last.CanDelete || !last.Persist {
		t.Errorf("the source is left taking deletes beside the kept copy: %+v", cluster.readonlyReqs)
	}
}

func TestLiveMoveVolumeAbortKeepsAnUnreadableCopyOnAnotherDisk(t *testing.T) {
	cluster := copyOnAnotherDisk(withEntries(), withEntries())
	cluster.statusFailures[string(dstAddr)] = 3 // none before the copy, then unreadable on both checks

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{DiskType: "ssd"})
	if !errors.Is(err, ErrSourceKeptReadonly) {
		t.Fatalf("expected both copies kept, got: %v", err)
	}
	if callIndex(cluster.callList(), "dst:8080 VolumeDelete") >= 0 {
		t.Fatalf("deleted a copy it could not check: %v", cluster.callList())
	}
}

func TestLiveMoveVolumeCanceledMoveKeepsACopyOnAnotherDiskThatTookWrites(t *testing.T) {
	// A caller that froze the source itself, as volume.tier.move does, cancels
	// the move after the copy while the copy has taken a write.
	cluster := copyOnAnotherDisk(withEntries(), withEntries(idxEntry{9, 392, 100}))
	cluster.readonly[string(srcAddr)] = true
	cluster.errs["dst:8080 VolumeTailReceiver"] = context.Canceled

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := cluster.mover().LiveMoveVolume(ctx, 7, srcAddr, dstAddr, VolumeMoveOptions{DiskType: "ssd", IdleTimeout: time.Minute})
	if !errors.Is(err, ErrSourceKeptReadonly) || !errors.Is(err, context.Canceled) {
		t.Fatalf("expected the canceled move to keep both copies, got: %v", err)
	}
	if callIndex(cluster.callList(), "dst:8080 VolumeDelete") >= 0 {
		t.Fatalf("deleted a copy that may hold writes the source lacks: %v", cluster.callList())
	}
	// The source was readonly before the move, so its first freeze was not
	// persisted; keeping the copy persists it.
	calls := cluster.callList()
	if first, last := cluster.readonlyReqs[0], cluster.readonlyReqs[len(cluster.readonlyReqs)-1]; first.Persist || !last.Persist || calls[len(calls)-1] != "src:8080 VolumeMarkReadonly" {
		t.Errorf("expected the source's freeze persisted only on the keep path: %v %+v", calls, cluster.readonlyReqs)
	}
}

func TestLiveMoveVolumeAbortKeepsACopyOnAnotherDiskItCannotFreeze(t *testing.T) {
	cluster := copyOnAnotherDisk(withEntries(), withEntries())
	cluster.errs["dst:8080 VolumeMarkReadonly"] = errors.New("target unreachable")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{DiskType: "ssd"})
	if !errors.Is(err, ErrSourceKeptReadonly) || !strings.Contains(err.Error(), "may still take writes") {
		t.Fatalf("expected the copy kept and reported as possibly writable, got: %v", err)
	}
	if callIndex(cluster.callList(), "dst:8080 VolumeDelete") >= 0 {
		t.Fatalf("deleted a copy it could not freeze: %v", cluster.callList())
	}
}

func TestLiveMoveVolumeAbortDeletesAnUnreadableCopyOnTheSourceDisk(t *testing.T) {
	// volume.balance asks for the volume's own disk type. With the copy's
	// status unreadable, the source's disk type shows the copy shares its
	// layout, and the abort removes the copy as before.
	cluster := newFakeCluster()
	cluster.status[string(srcAddr)] = onDisk("ssd", volumeStatus(1000, 100, 10))
	cluster.status[string(dstAddr)] = onDisk("ssd", volumeStatus(1000, 100, 10))
	cluster.statusFailures[string(dstAddr)] = 2 // none before the copy, then unreadable
	cluster.errs["dst:8080 VolumeTailReceiver"] = errors.New("tail failed")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{DiskType: "ssd"})
	if err == nil || errors.Is(err, ErrSourceKeptReadonly) {
		t.Fatalf("expected a plain abort, got: %v", err)
	}
	calls := cluster.callList()
	if fmt.Sprint(calls[len(calls)-2:]) != fmt.Sprint([]string{"dst:8080 VolumeDelete", "src:8080 VolumeMarkWritable"}) {
		t.Fatalf("expected target cleanup then source restore, got: %v", calls)
	}
}

func TestLiveMoveVolumeAbortTakesHddAndAnEmptyDiskTypeAsOne(t *testing.T) {
	cluster := newFakeCluster()
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = onDisk("hdd", volumeStatus(1100, 116, 11))
	cluster.statusFailures[string(dstAddr)] = 1 // no volume on the target before the copy
	cluster.errs["dst:8080 VolumeTailReceiver"] = errors.New("tail failed")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{DiskType: "hdd"})
	if err == nil || errors.Is(err, ErrSourceKeptReadonly) {
		t.Fatalf("expected a plain abort, got: %v", err)
	}
	if callIndex(cluster.callList(), "dst:8080 VolumeMarkReadonly") >= 0 {
		t.Fatalf("froze a copy on the source's disk type: %v", cluster.callList())
	}
}

func TestLiveMoveVolumeAbortDeletesACopyOnTheSourceDisk(t *testing.T) {
	// Beside the readonly source in one layout the copy is handed no writes;
	// only deletes reach it, and the abort removes it as before.
	cluster := newFakeCluster()
	cluster.status[string(srcAddr)] = onDisk("ssd", volumeStatus(1000, 100, 10))
	cluster.status[string(dstAddr)] = onDisk("ssd", volumeStatus(1100, 132, 10))
	cluster.statusFailures[string(dstAddr)] = 1 // no volume on the target before the copy
	cluster.errs["dst:8080 VolumeTailReceiver"] = errors.New("tail failed")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{DiskType: "ssd"})
	if err == nil || errors.Is(err, ErrSourceKeptReadonly) {
		t.Fatalf("expected a plain abort, got: %v", err)
	}
	calls := cluster.callList()
	if callIndex(calls, "dst:8080 VolumeMarkReadonly") >= 0 {
		t.Fatalf("froze a copy on the source's disk type: %v", calls)
	}
	if fmt.Sprint(calls[len(calls)-2:]) != fmt.Sprint([]string{"dst:8080 VolumeDelete", "src:8080 VolumeMarkWritable"}) {
		t.Fatalf("expected target cleanup then source restore, got: %v", calls)
	}
}

func TestLiveMoveVolumeTailErrorToleratedForReadonlySource(t *testing.T) {
	// A volume that was already readonly before the move was frozen for the
	// whole copy, so a failed tail has nothing to deliver.
	cluster := newFakeCluster()
	cluster.readonly[string(srcAddr)] = true
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(1000, 100, 10)
	cluster.statusFailures[string(dstAddr)] = 1 // no volume on the target before the copy
	cluster.errs["dst:8080 VolumeTailReceiver"] = errors.New("tail failed")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{IdleTimeout: time.Millisecond})
	if err != nil {
		t.Fatalf("LiveMoveVolume on readonly source with failed tail: %v", err)
	}

	calls := cluster.callList()
	if calls[len(calls)-1] != "src:8080 VolumeDelete" {
		t.Fatalf("move did not complete with source delete: %v", calls)
	}
}

func TestLiveMoveVolumeKeepsReadonlySourceWhenTargetCannotSync(t *testing.T) {
	cluster := newFakeCluster()
	cluster.readonly[string(srcAddr)] = true
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(1000, 100, 10)
	cluster.statusFailures[string(dstAddr)] = 1 // no volume on the target before the copy
	cluster.errs["dst:8080 VolumeTailReceiver"] = status.Error(codes.DataLoss, "sync failed")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{IdleTimeout: time.Millisecond})
	if err == nil {
		t.Fatal("the move went through although the target could not sync its copy")
	}
	// Without a disk type no revision is recorded to compare the copy from,
	// so the copy, which may have taken deletes, is kept too.
	calls := cluster.callList()
	if !errors.Is(err, ErrSourceKeptReadonly) || callIndex(calls, "src:8080 VolumeDelete") >= 0 || callIndex(calls, "dst:8080 VolumeDelete") >= 0 {
		t.Fatalf("expected both copies kept, got: %v %v", err, calls)
	}
}

func TestLiveMoveVolumeComparesACopyOnTheSourceDiskThatCannotSync(t *testing.T) {
	// The copy took a delete the source lacks: the source takes it before the
	// copy goes, as for a copy on another disk type.
	cluster := copyOnAnotherDisk(withEntries(), withEntries(idxEntry{2, 392, int32(types.TombstoneFileSize)}))
	cluster.status[string(srcAddr)] = onDisk("ssd", cluster.status[string(srcAddr)])
	cluster.errs["dst:8080 VolumeTailReceiver"] = status.Error(codes.DataLoss, "sync failed")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{DiskType: "ssd"})
	if err == nil || errors.Is(err, ErrSourceKeptReadonly) {
		t.Fatalf("expected a plain abort, got: %v", err)
	}
	if len(cluster.batchDeleteReqs[string(srcAddr)]) != 1 {
		t.Fatalf("expected the source to take the copy's delete: %+v", cluster.batchDeleteReqs)
	}
	calls := cluster.callList()
	if callIndex(calls, "dst:8080 VolumeMarkReadonly") < 0 || callIndex(calls, "dst:8080 VolumeDelete") < 0 {
		t.Fatalf("expected the copy frozen, compared and deleted, got: %v", calls)
	}
}

func TestLiveMoveVolumeTailFailureAbortsWhenSourceStillChanging(t *testing.T) {
	// A tolerated tail failure substitutes a drain barrier: the source status
	// must hold still across the idle window, or the move aborts.
	cluster := newFakeCluster()
	cluster.readonly[string(srcAddr)] = true
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(1000, 100, 10)
	cluster.statusFailures[string(dstAddr)] = 1 // no volume on the target before the copy
	cluster.statusSeq[string(srcAddr)] = []*volume_server_pb.ReadVolumeFileStatusResponse{
		volumeStatus(1000, 100, 10),
		volumeStatus(1024, 116, 11), // a straggler landed between the two reads
	}
	cluster.errs["dst:8080 VolumeTailReceiver"] = errors.New("tail failed")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{IdleTimeout: time.Millisecond})
	if err == nil || !strings.Contains(err.Error(), "still changing") {
		t.Fatalf("expected still-changing abort, got: %v", err)
	}

	for _, call := range cluster.callList() {
		if call == "src:8080 VolumeDelete" {
			t.Fatalf("source deleted while still changing: %v", cluster.callList())
		}
	}
}

func TestLiveMoveVolumeSourceDeleteFailureKeepsBothReadonly(t *testing.T) {
	// Past verification the target is complete and may hold new writes, and
	// the failed delete may or may not have reached the source. Deleting the
	// target or reopening the source could fork the volume; keep everything
	// readonly for a re-run.
	cluster := newFakeCluster()
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(1000, 100, 10)
	cluster.errs["src:8080 VolumeDelete"] = errors.New("delete timed out")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err == nil {
		t.Fatal("expected source delete failure")
	}
	if !errors.Is(err, ErrSourceKeptReadonly) {
		t.Fatalf("error does not mark the source as deliberately kept readonly: %v", err)
	}

	for _, call := range cluster.callList() {
		if call == "dst:8080 VolumeDelete" {
			t.Fatalf("deleted the verified target copy after a failed source delete: %v", cluster.callList())
		}
		if call == "src:8080 VolumeMarkWritable" {
			t.Fatalf("restored source writability next to a mounted verified copy: %v", cluster.callList())
		}
	}
}

func TestLiveMoveVolumeRefusesRecopyOverCompleteTarget(t *testing.T) {
	// A readonly source next to a target already holding a copy that is not
	// behind it is the signature of a previous move whose source delete
	// failed; recopying would tear down the possibly-authoritative target.
	cluster := newFakeCluster()
	cluster.readonly[string(srcAddr)] = true
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(1000, 100, 10)

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err == nil || !strings.Contains(err.Error(), "already has a copy") {
		t.Fatalf("expected recopy refusal, got: %v", err)
	}
	if !errors.Is(err, ErrSourceKeptReadonly) {
		t.Fatalf("refusal does not mark the source as deliberately kept readonly: %v", err)
	}

	for _, call := range cluster.callList() {
		if call == "dst:8080 VolumeCopy" || call == "dst:8080 VolumeDelete" {
			t.Fatalf("touched the possibly-authoritative target: %v", cluster.callList())
		}
	}
}

func TestLiveMoveVolumeReadonlySourceUnknownTargetRefused(t *testing.T) {
	// With a readonly source, an unreachable target probe must fail closed:
	// the target could hold the authoritative copy of a previous move.
	cluster := newFakeCluster()
	cluster.readonly[string(srcAddr)] = true
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.statusFailures[string(dstAddr)] = 1
	cluster.statusFailureErr = status.Error(codes.Unavailable, "connection refused")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err == nil || !errors.Is(err, ErrSourceKeptReadonly) {
		t.Fatalf("expected fail-closed refusal, got: %v", err)
	}

	for _, call := range cluster.callList() {
		if call == "dst:8080 VolumeCopy" {
			t.Fatalf("copied over a target in unknown state: %v", cluster.callList())
		}
	}
}

func TestLiveMoveVolumePreFrozenSourceMissingRustTargetProceeds(t *testing.T) {
	// The Rust volume server answers a missing volume with codes.NotFound
	// (the Go server uses a plain error, code Unknown). Both are definitive
	// absence: with a pre-frozen source (tiering freezes before moving), a
	// NotFound misclassified as "unknown" would refuse the move with
	// ErrSourceKeptReadonly — and tiering callers then deliberately skip
	// thawing, stranding every replica readonly after an ordinary move.
	cluster := newFakeCluster()
	cluster.readonly[string(srcAddr)] = true
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(1000, 100, 10)
	cluster.statusFailures[string(dstAddr)] = 1
	cluster.statusFailureErr = status.Error(codes.NotFound, "not found volume id 7")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err != nil {
		t.Fatalf("LiveMoveVolume to an empty Rust target: %v", err)
	}

	calls := cluster.callList()
	if calls[len(calls)-1] != "src:8080 VolumeDelete" {
		t.Fatalf("move did not complete with source delete: %v", calls)
	}
}

func TestLiveMoveVolumeReadonlySourceExistingTargetRefused(t *testing.T) {
	// No client-side observation can prove an existing copy is a stale
	// remnant rather than the authoritative copy of an unfinished move —
	// compaction shrinks the authoritative copy below the stale source, and
	// any snapshot can be invalidated by a write right after it. Even a
	// target that reads as behind is refused.
	cluster := newFakeCluster()
	cluster.readonly[string(srcAddr)] = true
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(900, 90, 9)

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err == nil || !errors.Is(err, ErrSourceKeptReadonly) {
		t.Fatalf("expected fail-closed refusal, got: %v", err)
	}

	for _, call := range cluster.callList() {
		if call == "dst:8080 VolumeCopy" || call == "dst:8080 VolumeDelete" {
			t.Fatalf("touched a possibly-authoritative target: %v", cluster.callList())
		}
	}
}

func TestCopyVolumeLeavesReadonlySourceUntouched(t *testing.T) {
	// The copy is non-destructive, so a readonly-reporting source (possibly
	// only transiently, e.g. low disk) is not hard-marked.
	cluster := newFakeCluster()
	cluster.readonly[string(srcAddr)] = true

	_, err := cluster.mover().CopyVolume(context.Background(), 7, srcAddr, dstAddr, "", 0, true, nil)
	if err != nil {
		t.Fatalf("CopyVolume: %v", err)
	}

	for _, call := range cluster.callList() {
		if call == "src:8080 VolumeMarkReadonly" || call == "src:8080 VolumeMarkWritable" {
			t.Fatalf("readonly source touched by a non-destructive copy: %v", cluster.callList())
		}
	}
}

func TestLiveMoveVolumeTargetAheadCommits(t *testing.T) {
	// The target serves writes while the move tails; a target that got ahead
	// holds those acknowledged writes, and the move must commit so they stay
	// on the surviving copy.
	cluster := newFakeCluster()
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(1100, 110, 11)

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err != nil {
		t.Fatalf("LiveMoveVolume with target ahead: %v", err)
	}

	calls := cluster.callList()
	if calls[len(calls)-1] != "src:8080 VolumeDelete" {
		t.Fatalf("move did not commit with source delete: %v", calls)
	}
}

func TestLiveMoveVolumeRejectsSameServer(t *testing.T) {
	// The second target is the same server written with an explicit grpc port;
	// the guard must see through the representation difference.
	for _, target := range []pb.ServerAddress{srcAddr, pb.ServerAddress("src:8080.18080")} {
		cluster := newFakeCluster()

		err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, target, VolumeMoveOptions{})
		if err == nil || !strings.Contains(err.Error(), "its own server") {
			t.Fatalf("target %q: expected same-server rejection, got: %v", target, err)
		}
		if len(cluster.callList()) != 0 {
			t.Fatalf("target %q: RPCs issued for a rejected move: %v", target, cluster.callList())
		}
	}
}

func TestLiveMoveVolumeReadonlyMarkFailureRestores(t *testing.T) {
	// The marking RPC can fail after the server applied the mark (e.g. its
	// master notification failed), so a mark error must still restore.
	cluster := newFakeCluster()
	cluster.errs["src:8080 VolumeMarkReadonly"] = errors.New("master notification failed")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err == nil || !strings.Contains(err.Error(), "mark volume") {
		t.Fatalf("expected mark-readonly error, got: %v", err)
	}

	calls := cluster.callList()
	if calls[len(calls)-1] != "src:8080 VolumeMarkWritable" {
		t.Fatalf("source writability not restored after failed readonly mark: %v", calls)
	}
}

func TestLiveMoveVolumeReportsASourceWithoutTheVolume(t *testing.T) {
	// A caller that planned many moves from one topology reads this for a volume
	// deleted since, and must be able to tell it from a move that went wrong.
	cluster := newFakeCluster()
	cluster.dropVolume(srcAddr)

	var out strings.Builder
	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{Writer: &out})
	if !errors.Is(err, ErrSourceGone) {
		t.Fatalf("error does not say that the source has no such volume: %v", err)
	}
	assertCalls(t, cluster.callList(), []string{"src:8080 VolumeStatus", "src:8080 ReadVolumeFileStatus"})
	if out.Len() != 0 {
		t.Errorf("advice given about a volume that does not exist: %s", out.String())
	}
}

func TestLiveMoveVolumeReportsAVolumeDeletedDuringTheMove(t *testing.T) {
	// Deleting a collection deletes the source and the mounted copy alike.
	// Neither is left to be reconciled, so nothing is kept readonly.
	for _, diskType := range []string{"", "ssd"} {
		for _, deletedAt := range []string{"dst:8080 VolumeCopy", "dst:8080 VolumeTailReceiver"} {
			t.Run(fmt.Sprintf("diskType=%q %s", diskType, deletedAt), func(t *testing.T) {
				cluster := copyOnAnotherDisk(withEntries(), withEntries())
				cluster.onCall[deletedAt] = func() {
					cluster.dropVolume(srcAddr)
					cluster.dropVolume(dstAddr)
					cluster.errs[deletedAt] = status.Error(codes.Unknown, "not found volume id 7")
				}

				var out strings.Builder
				err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{DiskType: diskType, Writer: &out})
				if !errors.Is(err, ErrSourceGone) {
					t.Errorf("error does not say that the source has no such volume: %v", err)
				}
				if errors.Is(err, ErrSourceKeptReadonly) || strings.Contains(out.String(), "is left readonly") {
					t.Errorf("a deleted source reported as kept readonly: %v\n%s", err, out.String())
				}
			})
		}
	}
}

func TestLiveMoveVolumeRestoresTheSourceWhenOnlyTheCopyIsDeleted(t *testing.T) {
	for _, diskType := range []string{"", "ssd"} {
		t.Run(fmt.Sprintf("diskType=%q", diskType), func(t *testing.T) {
			cluster := copyOnAnotherDisk(withEntries(), withEntries())
			cluster.onCall["dst:8080 VolumeTailReceiver"] = func() { cluster.dropVolume(dstAddr) }

			err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{DiskType: diskType})
			if err == nil || errors.Is(err, ErrSourceKeptReadonly) || errors.Is(err, ErrSourceGone) {
				t.Errorf("expected an ordinary failure, got: %v", err)
			}
			calls := cluster.callList()
			if calls[len(calls)-1] != "src:8080 VolumeMarkWritable" {
				t.Errorf("the only copy left was not reopened: %v", calls)
			}
		})
	}
}

func TestLiveMoveVolumeDoesNotTakeAFailingSourceForOneWithoutTheVolume(t *testing.T) {
	unreachable := status.Error(codes.Unavailable, "connection refused")
	for name, prepare := range map[string]func(*fakeCluster){
		"unreachable": func(c *fakeCluster) {
			c.errs["src:8080 VolumeStatus"] = unreachable
			c.errs["src:8080 ReadVolumeFileStatus"] = unreachable
		},
		"mark refused": func(c *fakeCluster) {
			c.errs["src:8080 VolumeMarkReadonly"] = errors.New("master unreachable")
		},
		"mark refused, readonly before": func(c *fakeCluster) {
			c.readonly[string(srcAddr)] = true
			c.errs["src:8080 VolumeMarkReadonly"] = errors.New("master unreachable")
		},
		"copy failed, reopening refused": func(c *fakeCluster) {
			c.errs["dst:8080 VolumeCopy"] = errors.New("no space left")
			c.errs["src:8080 VolumeMarkWritable"] = errors.New("master unreachable")
		},
	} {
		t.Run(name, func(t *testing.T) {
			cluster := newFakeCluster()
			cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
			prepare(cluster)

			err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
			if err == nil || errors.Is(err, ErrSourceGone) {
				t.Errorf("expected a failure of a volume that still exists, got: %v", err)
			}
		})
	}
}

func TestReplicateVolumePropagatesThroughput(t *testing.T) {
	cluster := newFakeCluster()

	if err := cluster.mover().ReplicateVolume(context.Background(), 7, srcAddr, dstAddr, "ssd", 55, nil); err != nil {
		t.Fatalf("ReplicateVolume: %v", err)
	}
	copyReq := cluster.copyReqs[0]
	if copyReq.IoBytePerSecond != 55 || copyReq.DiskType != "ssd" {
		t.Errorf("replicate request not propagated: %+v", copyReq)
	}
}

func TestCopyVolumeRestoreWritable(t *testing.T) {
	for _, restoreWritable := range []bool{true, false} {
		cluster := newFakeCluster()
		_, err := cluster.mover().CopyVolume(context.Background(), 7, srcAddr, dstAddr, "", 0, restoreWritable, nil)
		if err != nil {
			t.Fatalf("CopyVolume(restoreWritable=%v): %v", restoreWritable, err)
		}
		restored := false
		for _, call := range cluster.callList() {
			if call == "src:8080 VolumeMarkWritable" {
				restored = true
			}
		}
		if restored != restoreWritable {
			t.Errorf("restoreWritable=%v but writability restored=%v", restoreWritable, restored)
		}
	}
}

func TestLiveMoveVolumeReadonlySourceFreezeNotPersisted(t *testing.T) {
	// A readonly-reporting source may be only transiently so (e.g. low disk);
	// the hard mark over it must not outlive a restart, and the copy keeps
	// whatever state the source had.
	cluster := newFakeCluster()
	cluster.readonly[string(srcAddr)] = true
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.status[string(dstAddr)] = volumeStatus(1000, 100, 10)
	cluster.statusFailures[string(dstAddr)] = 1

	if err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{}); err != nil {
		t.Fatalf("LiveMoveVolume: %v", err)
	}
	if cluster.readonlyReqs[0].Persist {
		t.Errorf("freeze of an already-readonly source persisted: %+v", cluster.readonlyReqs[0])
	}
	for _, call := range cluster.callList() {
		if call == "dst:8080 VolumeMarkWritable" {
			t.Fatalf("copy of a readonly source made writable: %v", cluster.callList())
		}
	}
}

func TestLiveMoveVolumeTargetReopenFailureRestores(t *testing.T) {
	// A target left with the copied freeze would refuse the tailed writes;
	// abort, drop the copy and reopen the source.
	cluster := newFakeCluster()
	cluster.status[string(srcAddr)] = volumeStatus(1000, 100, 10)
	cluster.errs["dst:8080 VolumeMarkWritable"] = errors.New("target unreachable")

	err := cluster.mover().LiveMoveVolume(context.Background(), 7, srcAddr, dstAddr, VolumeMoveOptions{})
	if err == nil || !strings.Contains(err.Error(), "mark volume 7 writable on dst:8080") {
		t.Fatalf("expected target reopen error, got: %v", err)
	}
	calls := cluster.callList()
	for _, call := range calls {
		if call == "dst:8080 VolumeTailReceiver" {
			t.Fatalf("tailed into a target that is still frozen: %v", calls)
		}
	}
	if fmt.Sprint(calls[len(calls)-2:]) != fmt.Sprint([]string{"dst:8080 VolumeDelete", "src:8080 VolumeMarkWritable"}) {
		t.Fatalf("expected target cleanup then source restore, got: %v", calls)
	}
}

func TestCopyVolumeFreezeNotPersisted(t *testing.T) {
	// A copy leaves the source serving, so its freeze must not outlive a crash.
	cluster := newFakeCluster()
	if _, err := cluster.mover().CopyVolume(context.Background(), 7, srcAddr, dstAddr, "", 0, false, nil); err != nil {
		t.Fatalf("CopyVolume: %v", err)
	}
	if cluster.readonlyReqs[0].Persist {
		t.Errorf("copy freeze persisted: %+v", cluster.readonlyReqs[0])
	}
}
