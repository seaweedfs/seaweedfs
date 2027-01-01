package topology

import (
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/raft"
	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

// newFileIdTestTopology is a master's topology without a raft server: what it
// records as handed out applies to itself only, and a test carries it over to
// the next master the way the raft log would.
func newFileIdTestTopology() *Topology {
	return NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
}

// handOut is what PickForWrite does for the file id of one upload.
func handOut(t *testing.T, topo *Topology) uint64 {
	t.Helper()
	id, err := topo.nextFileId(1)
	if err != nil {
		t.Fatalf("hand out a file id: %v", err)
	}
	return id
}

// A volume server reports the largest needle id it holds. The ids handed out
// to uploads that have not landed are above it, so a master that takes over
// must not count on from the report: it has to start past what the masters
// before it recorded as handed out. That holds again for the master after it,
// when none of the ids in between has landed either.
func TestMasterTakingOverStartsPastTheFileIdsHandedOut(t *testing.T) {
	const written = 1000

	first := newFileIdTestTopology()
	first.Sequence.SetMax(written)
	handedOut := map[uint64]int{}
	for i := 0; i < 3; i++ {
		handedOut[handOut(t, first)] = 1
	}
	if len(handedOut) != 3 {
		t.Fatalf("the first master handed out %v, want three ids", handedOut)
	}
	recorded := first.FileIdCeiling()
	for id := range handedOut {
		if id <= written || id >= recorded {
			t.Fatalf("file id %d handed out with %d written and ids recorded up to %d", id, written, recorded)
		}
	}

	// None of the three uploads has landed: the servers still report 1000.
	for master := 2; master <= 3; master++ {
		next := newFileIdTestTopology()
		next.RaiseFileIdCeiling(recorded, "") // replayed from the raft log
		next.Sequence.SetMax(written)         // reported by the volume servers
		for i := 0; i < 3; i++ {
			id := handOut(t, next)
			if handedOut[id] != 0 {
				t.Fatalf("master %d handed out file id %d, which master %d handed out before it", master, id, handedOut[id])
			}
			handedOut[id] = master
		}
		recorded = next.FileIdCeiling()
	}
}

// The master that records a ceiling goes on counting where it was: the ids up
// to the ceiling are its own to hand out, and one record covers a step of them.
func TestRecordingAFileIdCeilingKeepsTheSequence(t *testing.T) {
	topo := newFileIdTestTopology()
	topo.Sequence.SetMax(1000)
	first := handOut(t, topo)
	recorded := topo.FileIdCeiling()
	for want := first + 1; want < first+100; want++ {
		if id := handOut(t, topo); id != want {
			t.Fatalf("handed out file id %d, want %d", id, want)
		}
	}
	if got := topo.FileIdCeiling(); got != recorded {
		t.Fatalf("ceiling moved from %d to %d within a step of ids", recorded, got)
	}

	// crossing the ceiling records the next one, and no id is at or past it
	topo.Sequence.SetMax(recorded - 2)
	for i := 0; i < 3; i++ {
		if id := handOut(t, topo); id >= topo.FileIdCeiling() {
			t.Fatalf("file id %d handed out at or past the recorded ceiling %d", id, topo.FileIdCeiling())
		}
	}
	if topo.FileIdCeiling() == recorded {
		t.Fatalf("ids handed out past the ceiling %d without a new record", recorded)
	}
}

// catchingUpRaftServer is the raft server of a master that has just taken
// over: the entries the master before it committed are applied on the way to
// its own first one.
type catchingUpRaftServer struct {
	raft.Server
	topo    *Topology
	pending uint64 // a ceiling the previous master recorded, not applied here yet
}

func (s *catchingUpRaftServer) Do(command raft.Command) (interface{}, error) {
	if s.pending != 0 {
		s.topo.RaiseFileIdCeiling(s.pending, "previous")
		s.pending = 0
	}
	c := command.(*MaxVolumeIdCommand)
	s.topo.RaiseFileIdCeiling(c.FileIdCeiling, c.FileIdCeilingBy)
	return nil, nil
}

// A master that has just taken over may not have applied the last ceiling of
// the one before it when its first assignment comes. The id it has drawn by
// then may be one the other master handed out: it must not go out.
func TestMasterTakingOverDropsAFileIdDrawnBeforeItCaughtUp(t *testing.T) {
	const applied, pending = 5000, 9000 // the previous master handed out ids up to 9000

	topo := newFileIdTestTopology()
	topo.RaiseFileIdCeiling(applied, "")
	topo.RaftServer = &catchingUpRaftServer{topo: topo, pending: pending}

	for i := 0; i < 3; i++ {
		if id := handOut(t, topo); id < pending {
			t.Fatalf("file id %d handed out, below the %d the master before recorded as handed out", id, pending)
		}
	}
}

// Ids made from the clock cannot be handed out twice, and are far apart:
// recording a ceiling for them would cost a raft entry per id.
func TestSnowflakeFileIdsRecordNoCeiling(t *testing.T) {
	seq, err := sequence.NewSnowflakeSequencer("127.0.0.1:9333", 1)
	if err != nil {
		t.Fatal(err)
	}
	topo := NewTopology("test", seq, 32*1024, 5, false)
	handOut(t, topo)
	if got := topo.FileIdCeiling(); got != 0 {
		t.Fatalf("ceiling %d recorded for a snowflake id", got)
	}
	// The ids of the largest batch are not in the next one. Those of a larger one would be.
	first, err := topo.nextFileId(sequence.MaxSnowflakeCount)
	if err != nil {
		t.Fatal(err)
	}
	if id := handOut(t, topo); id < first+sequence.MaxSnowflakeCount {
		t.Fatalf("handed out id %d of the batch from %d again", id, first)
	}
	if first, err := topo.nextFileId(sequence.MaxSnowflakeCount + 1); err == nil {
		t.Fatalf("handed out %d ids from %d, and then %d", sequence.MaxSnowflakeCount+1, first, handOut(t, topo))
	}
}

// Assignments run side by side: no id goes out twice or at the ceiling, and
// crossing it does not take a record per assignment that was waiting.
func TestConcurrentAssignmentsShareAFileIdCeiling(t *testing.T) {
	topo := newFileIdTestTopology()
	records := &countingRaftServer{topo: topo}
	topo.RaftServer = records
	topo.Sequence.SetMax(1000)
	handOut(t, topo)
	topo.Sequence.SetMax(topo.FileIdCeiling() - 500) // about to cross

	const workers, each = 16, 200
	ids := make(chan uint64, workers*each)
	done := make(chan struct{})
	for w := 0; w < workers; w++ {
		go func() {
			defer func() { done <- struct{}{} }()
			for i := 0; i < each; i++ {
				id, err := topo.nextFileId(1)
				if err != nil {
					t.Errorf("hand out a file id: %v", err)
					return
				}
				ids <- id
			}
		}()
	}
	for w := 0; w < workers; w++ {
		<-done
	}
	close(ids)
	seen := map[uint64]bool{}
	for id := range ids {
		if seen[id] {
			t.Fatalf("file id %d handed out twice", id)
		}
		if id >= topo.FileIdCeiling() {
			t.Fatalf("file id %d handed out at or past the ceiling %d", id, topo.FileIdCeiling())
		}
		seen[id] = true
	}
	if got := records.count.Load(); got > 3 {
		t.Fatalf("%d ceilings recorded for one crossing", got)
	}
}

type countingRaftServer struct {
	raft.Server
	topo  *Topology
	count atomic.Int32
}

func (s *countingRaftServer) Do(command raft.Command) (interface{}, error) {
	s.count.Add(1)
	c := command.(*MaxVolumeIdCommand)
	s.topo.RaiseFileIdCeiling(c.FileIdCeiling, c.FileIdCeilingBy)
	return nil, nil
}

// One draw can be larger than the step a ceiling is recorded ahead by: the
// record after it has to leave room for the whole of the next draw.
func TestFileIdDrawLargerThanTheCeilingStep(t *testing.T) {
	topo := newFileIdTestTopology()
	records := &countingRaftServer{topo: topo}
	topo.RaftServer = records
	topo.Sequence.SetMax(1000)

	const count = fileIdCeilingStep + 1
	for i := 0; i < 3; i++ {
		id, err := topo.nextFileId(count)
		if err != nil {
			t.Fatalf("hand out %d file ids: %v", count, err)
		}
		if id+count > topo.FileIdCeiling() {
			t.Fatalf("file ids %d..%d handed out past the ceiling %d", id, id+count-1, topo.FileIdCeiling())
		}
	}
	if got := records.count.Load(); got > 6 {
		t.Fatalf("%d ceilings recorded for 3 draws", got)
	}

	if _, err := topo.nextFileId(math.MaxUint32 + 1); err == nil {
		t.Fatalf("handed out more file ids at once than the sequence can be checked against")
	}
}

// A volume server can report a needle id near the largest one: a draw there
// is refused rather than recording a ceiling that wraps around.
func TestFileIdDrawNearTheLargestId(t *testing.T) {
	topo := newFileIdTestTopology()
	records := &countingRaftServer{topo: topo}
	topo.RaftServer = records
	topo.Sequence.SetMax(math.MaxUint64 - 2)

	for i := 0; i < 2; i++ {
		if id, err := topo.nextFileId(2); err == nil {
			t.Fatalf("handed out file id %d next to the largest one", id)
		}
	}
	if got := records.count.Load(); got != 0 {
		t.Fatalf("%d ceilings recorded for draws that were refused", got)
	}
}

// A needle id no master hands out, such as one under a fid a client made up,
// pinned the sequence at the largest id, and every assignment after it failed.
func TestOutOfRangeReportedFileKeyKeepsFileIdsComing(t *testing.T) {
	for _, bad := range []uint64{math.MaxUint64, math.MaxUint64 - unrecordedFileIdMargin, fileIdLimit, fileIdLimit - 1, fileIdLimit - unrecordedFileIdMargin - fileIdCeilingStep, fileIdLimit - unrecordedFileIdMargin - 4*fileIdCeilingStep, fileIdLimit - reservedFileIds} {
		topo, good := newFileIdTestTopology(), newFileIdTestTopology()
		good.ReportMaxFileKey("good:8080", 1000)
		topo.ReportMaxFileKey("good:8080", 1000)
		topo.ReportMaxFileKey("bad:8080", bad)
		topo.ReportMaxFileKey("bad:8080", bad)
		for i := 0; i < 3; i++ {
			if id, want := handOut(t, topo), handOut(t, good); id != want || id <= 1000 {
				t.Fatalf("file id %d handed out after a report of %d, want %d as without it", id, bad, want)
			}
		}
	}

	topo := newFileIdTestTopology()
	topo.ReportMaxFileKey("good:8080", fileIdLimit-reservedFileIds-1)
	if id := handOut(t, topo); id < fileIdLimit-reservedFileIds {
		t.Fatalf("file id %d handed out after a report just under the limit, want one past it", id)
	}
}

// A master that followed such a report recorded a ceiling near the largest id
// through raft. Replaying it must not use the ids up again.
func TestOutOfRangeRecordedCeilingIsIgnored(t *testing.T) {
	topo := newFileIdTestTopology()
	topo.RaiseFileIdCeiling(5000, "")
	topo.RaiseFileIdCeiling(math.MaxUint64-fileIdCeilingStep, "")
	if got := topo.FileIdCeiling(); got != 5000 {
		t.Fatalf("file id ceiling %d, want 5000", got)
	}
	if id := handOut(t, topo); id < 5000 || id >= fileIdLimit {
		t.Fatalf("file id %d handed out, want one at or past 5000 and below %d", id, uint64(fileIdLimit))
	}
}

// A draw near the limit is refused rather than recording a ceiling past it.
func TestFileIdDrawNearTheLimit(t *testing.T) {
	topo := newFileIdTestTopology()
	records := &countingRaftServer{topo: topo}
	topo.RaftServer = records
	topo.Sequence.SetMax(fileIdLimit - fileIdCeilingStep)
	if id, err := topo.nextFileId(1); err == nil {
		t.Fatalf("handed out file id %d next to the limit", id)
	}
	if got := records.count.Load(); got != 0 {
		t.Fatalf("%d ceilings recorded for a draw that was refused", got)
	}
}

// sameCeilingRaftServer is a master that has just taken over and proposes, as
// its first ceiling, the very one the master before it recorded last and it
// has not applied yet.
type sameCeilingRaftServer struct {
	raft.Server
	topo     *Topology
	previous uint64
}

func (s *sameCeilingRaftServer) Do(command raft.Command) (interface{}, error) {
	c := command.(*MaxVolumeIdCommand)
	if s.previous == 0 {
		s.previous = c.FileIdCeiling
		s.topo.RaiseFileIdCeiling(s.previous, "previous")
	}
	s.topo.RaiseFileIdCeiling(c.FileIdCeiling, c.FileIdCeilingBy)
	return nil, nil
}

// The ceiling alone does not tell whose record it is: the one the master
// before recorded moves the sequence even when this master proposed the same.
func TestMasterTakingOverWithTheSameFileIdCeilingAsTheOneBefore(t *testing.T) {
	topo := newFileIdTestTopology()
	topo.RaiseFileIdCeiling(5000, "")

	raftServer := &sameCeilingRaftServer{topo: topo}
	topo.RaftServer = raftServer
	for i := 0; i < 3; i++ {
		if id := handOut(t, topo); id < raftServer.previous {
			t.Fatalf("file id %d handed out, below the %d the master before recorded as handed out", id, raftServer.previous)
		}
	}
}

// An assignment that cannot record its file ids hands out none, so it does not
// count against the volume either.
func TestPickForWriteChargesNothingWhenTheFileIdsAreNotRecorded(t *testing.T) {
	topo, vl := setupPickTest(t, `{"dc1":{"rack1":{"server1":{"volumes":[{"id":1, "size":0, "replication":"000"}], "limit":10}}}}`, 30*1024*1024)
	topo.RaftServer = failingRaftServer{}
	rp, _ := super_block.NewReplicaPlacementFromString("000")

	if fid, _, _, _, err := topo.PickForWrite(1, &VolumeGrowOption{ReplicaPlacement: rp}, vl, 0); err == nil {
		t.Fatalf("file id %s handed out without a record of it", fid)
	}
	vl.accessLock.RLock()
	defer vl.accessLock.RUnlock()
	if pending := vl.sizeTracking[1].effectiveSize - vl.sizeTracking[1].reportedSize; pending != 0 {
		t.Fatalf("an assignment that failed charged the volume %d bytes", pending)
	}
}

// A master that kept no record of the ids it handed out, as before the ceiling
// existed, leaves no ceiling to start from, or one the ids have gone past. The
// largest id a volume server reports shows it, and the ids above that one may
// be in use without having landed.
func TestReportedFileKeyPastTheCeilingStartsAMarginOn(t *testing.T) {
	for _, tc := range []struct {
		name      string
		ceiling   uint64 // recorded by the masters before
		reported  uint64
		wantPast  uint64 // the first id handed out is past this one
		wantBelow uint64
	}{
		{name: "no ceiling recorded", reported: 1000, wantPast: 1000 + unrecordedFileIdMargin, wantBelow: math.MaxUint64},
		{name: "ids past the recorded ceiling", ceiling: 5000, reported: 6000, wantPast: 6000 + unrecordedFileIdMargin, wantBelow: math.MaxUint64},
		{name: "ids under the recorded ceiling", ceiling: 5000, reported: 3000, wantPast: 4999, wantBelow: 5000 + unrecordedFileIdMargin},
		{name: "a server that holds nothing", wantPast: 0, wantBelow: unrecordedFileIdMargin},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topo := newFileIdTestTopology()
			topo.RaiseFileIdCeiling(tc.ceiling, "")
			topo.ReportMaxFileKey("volume:8080", tc.reported)
			if id := handOut(t, topo); id <= tc.wantPast || id >= tc.wantBelow {
				t.Fatalf("file id %d handed out first, want one past %d and below %d", id, tc.wantPast, tc.wantBelow)
			}
		})
	}
}

// A volume server that reports only after the master that took over handed out
// ids holds none of them: its ids are past what the masters before recorded,
// even when under the ceiling this master recorded since.
func TestLateReportedFileKeyPastTheCeilingStartsAMarginOn(t *testing.T) {
	topo := newFileIdTestTopology()
	topo.ReportMaxFileKey("a:8080", 1000)
	first := handOut(t, topo)

	late := first + 10
	if late >= topo.FileIdCeiling() {
		t.Fatalf("the late report %d is not under the ceiling %d", late, topo.FileIdCeiling())
	}
	topo.ReportMaxFileKey("b:8080", late)
	if id := handOut(t, topo); id <= late+unrecordedFileIdMargin {
		t.Fatalf("file id %d handed out after a late report of %d, want one past %d", id, late, late+unrecordedFileIdMargin)
	}

	// a server that reported before holds the ids this master handed out
	own := handOut(t, topo)
	topo.ReportMaxFileKey("a:8080", own)
	if id := handOut(t, topo); id != own+1 {
		t.Fatalf("file id %d handed out after a known server reported %d, want %d", id, own, own+1)
	}
}

// A master that leads again, having stayed up, after one that records nothing
// led in between, as one of the previous version can during a rolling upgrade:
// that one went on from the servers' reports, below the ceiling this master
// recorded, and the ids it handed out may not have landed. This master must
// not count on from where it stopped.
func TestMasterLeadingAgainStartsPastItsOwnCeiling(t *testing.T) {
	topo := newFileIdTestTopology()
	topo.ReportMaxFileKey("a:8080", 1000)
	stopped := handOut(t, topo)
	recorded := topo.FileIdCeiling()

	topo.SetLastLeaderChangeTime(time.Now()) // the other master leads
	// it hands out ids up to recorded-1, of which stopped+50 lands
	topo.SetLastLeaderChangeTime(time.Now()) // this master leads again
	topo.ReportMaxFileKey("a:8080", stopped+50)
	if id := handOut(t, topo); id < recorded {
		t.Fatalf("file id %d handed out on leading again, the master in between may have handed out up to %d", id, recorded-1)
	}
	if ceiling := topo.FileIdCeiling(); ceiling <= recorded {
		t.Fatalf("file id ceiling %d on leading again, want one recorded past %d", ceiling, recorded)
	}
}

// A server that reported before a master that records nothing led in between
// reports late, after this master leads again and records a ceiling past the
// ids the master in between handed out. The report is its first since the
// leader changed, so it still starts the margin.
func TestKnownServerReportingLateAfterLeadingAgainStartsAMarginOn(t *testing.T) {
	topo := newFileIdTestTopology()
	topo.ReportMaxFileKey("a:8080", 1000)
	handOut(t, topo)
	recorded := topo.FileIdCeiling()

	topo.SetLastLeaderChangeTime(time.Now()) // the other master leads
	// it hands out ids past recorded, of which recorded+100 lands
	topo.SetLastLeaderChangeTime(time.Now()) // this master leads again
	handOut(t, topo)
	topo.ReportMaxFileKey("a:8080", recorded+100)
	if id := handOut(t, topo); id <= recorded+100+unrecordedFileIdMargin {
		t.Fatalf("file id %d handed out after a late report of %d, want one past %d", id, recorded+100, recorded+100+unrecordedFileIdMargin)
	}
}
