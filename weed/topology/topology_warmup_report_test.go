package topology

import (
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/sequence"
)

// newWarmingUpTopology is a leader that knew volumes at its leader change.
func newWarmingUpTopology(t *testing.T) *Topology {
	t.Helper()
	topo := NewTopology("test", sequence.NewMemorySequencer(), 1<<20, 5, false)
	topo.UpAdjustMaxVolumeId(7)
	topo.SetLastLeaderChangeTime(time.Now())
	require.True(t, topo.IsWarmingUp(), "precondition: the leader is warming up")
	return topo
}

// reporter is the data node a heartbeat from server reports through.
func reporter(t *testing.T, topo *Topology, server string) *DataNode {
	t.Helper()
	host, portText, err := net.SplitHostPort(server)
	require.NoError(t, err)
	port, err := strconv.Atoi(portText)
	require.NoError(t, err)
	return topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode(host, port, port+10000, host, "", map[string]uint32{"": 10})
}

// The warm-up ends as soon as every volume server it waits for has reported
// both its full volume list and its full ec shard list, in whichever form of
// address.
func TestWarmupEndsOnceTheExpectedServersReported(t *testing.T) {
	topo := newWarmingUpTopology(t)
	topo.ExpectWarmupReports(topo.WarmupTerm(), []string{"10.0.0.1:8080", "10.0.0.2:8080.18080"})

	topo.NoteWarmupReport(topo.WarmupTerm(), reporter(t, topo, "10.0.0.1:8080"), WarmupVolumes|WarmupEcShards)
	topo.NoteWarmupReport(topo.WarmupTerm(), reporter(t, topo, "10.0.0.2:8080"), WarmupVolumes)
	require.True(t, topo.IsWarmingUp(), "the warm-up ended before a server's ec shard list was applied")
	require.Positive(t, topo.RemainingWarmupDuration())

	topo.NoteWarmupReport(topo.WarmupTerm(), reporter(t, topo, "10.0.0.2:8080"), WarmupEcShards)
	require.False(t, topo.IsWarmingUp(), "the warm-up went on after every server it waits for reported")
	require.Zero(t, topo.RemainingWarmupDuration())
}

// Reports applied before the servers to wait for are named count as well.
func TestWarmupCountsReportsFromBeforeTheServersWereNamed(t *testing.T) {
	topo := newWarmingUpTopology(t)
	topo.NoteWarmupReport(topo.WarmupTerm(), reporter(t, topo, "10.0.0.1:8080"), WarmupVolumes|WarmupEcShards)
	require.True(t, topo.IsWarmingUp(), "the warm-up ended with nothing named to wait for")

	topo.ExpectWarmupReports(topo.WarmupTerm(), []string{"10.0.0.1:8080"})
	require.False(t, topo.IsWarmingUp())
}

// A server that has not reported keeps the warm-up going, whatever other
// servers report.
func TestWarmupWaitsForEveryExpectedServer(t *testing.T) {
	topo := newWarmingUpTopology(t)
	topo.ExpectWarmupReports(topo.WarmupTerm(), []string{"10.0.0.1:8080", "10.0.0.2:8080"})
	topo.NoteWarmupReport(topo.WarmupTerm(), reporter(t, topo, "10.0.0.1:8080"), WarmupVolumes|WarmupEcShards)
	topo.NoteWarmupReport(topo.WarmupTerm(), reporter(t, topo, "10.0.0.3:8080"), WarmupVolumes|WarmupEcShards)
	require.True(t, topo.IsWarmingUp())
}

// What was reported before a leader change does not count for the next one.
func TestWarmupForgetsReportsFromBeforeTheLeaderChange(t *testing.T) {
	topo := newWarmingUpTopology(t)
	topo.NoteWarmupReport(topo.WarmupTerm(), reporter(t, topo, "10.0.0.1:8080"), WarmupVolumes|WarmupEcShards)
	topo.SetLastLeaderChangeTime(time.Now())

	topo.ExpectWarmupReports(topo.WarmupTerm(), []string{"10.0.0.1:8080"})
	require.True(t, topo.IsWarmingUp(), "a report from before the leader change counted")
}

// The servers named for an earlier leader change, by a lookup that finished
// late, are not what a later warm-up waits for.
func TestWarmupIgnoresServersNamedForAnEarlierLeaderChange(t *testing.T) {
	topo := newWarmingUpTopology(t)
	earlier := topo.WarmupTerm()
	topo.SetLastLeaderChangeTime(time.Now())

	topo.ExpectWarmupReports(earlier, []string{"10.0.0.1:8080"})
	topo.NoteWarmupReport(topo.WarmupTerm(), reporter(t, topo, "10.0.0.1:8080"), WarmupVolumes|WarmupEcShards)
	require.True(t, topo.IsWarmingUp(), "servers named for an earlier leader change ended the warm-up")
}

// With nothing named to wait for, the warm-up runs its window.
func TestWarmupWithoutExpectedServersRunsItsWindow(t *testing.T) {
	topo := newWarmingUpTopology(t)
	topo.NoteWarmupReport(topo.WarmupTerm(), reporter(t, topo, "10.0.0.1:8080"), WarmupVolumes|WarmupEcShards)
	topo.ExpectWarmupReports(topo.WarmupTerm(), nil)
	require.True(t, topo.IsWarmingUp())
}

// A server that is unregistered after it reported counts as not reported
// again: its volumes leave the topology with it. Unregistering takes the
// report back before they go, so another server's report cannot end the
// warm-up while they are being removed.
func TestWarmupForgetsTheReportOfAServerThatLeft(t *testing.T) {
	topo := newWarmingUpTopology(t)
	dn := reporter(t, topo, "10.0.0.1:8080")
	topo.ExpectWarmupReports(topo.WarmupTerm(), []string{"10.0.0.1:8080", "10.0.0.2:8080"})
	topo.NoteWarmupReport(topo.WarmupTerm(), reporter(t, topo, "10.0.0.1:8080"), WarmupVolumes|WarmupEcShards)
	topo.UnRegisterDataNode(dn)
	topo.NoteWarmupReport(topo.WarmupTerm(), reporter(t, topo, "10.0.0.2:8080"), WarmupVolumes|WarmupEcShards)
	require.True(t, topo.IsWarmingUp(), "a server that left still counted as reported")

	topo.NoteWarmupReport(topo.WarmupTerm(), reporter(t, topo, "10.0.0.1:8080"), WarmupVolumes|WarmupEcShards)
	require.False(t, topo.IsWarmingUp(), "the server that came back and reported again did not count")
}

// A server that reconnects while it is being unregistered reports through
// the node that is going away, whose volumes the unregister removes: nothing
// reported through that node counts, during the unregister or after it. The
// node the server registers afresh afterwards does count.
func TestWarmupIgnoresReportsThroughANodeBeingUnregistered(t *testing.T) {
	topo := newWarmingUpTopology(t)
	topo.ExpectWarmupReports(topo.WarmupTerm(), []string{"10.0.0.1:8080"})
	leaving := reporter(t, topo, "10.0.0.1:8080")

	topo.retireFromWarmup(leaving) // where UnRegisterDataNode starts
	topo.NoteWarmupReport(topo.WarmupTerm(), leaving, WarmupVolumes|WarmupEcShards)
	require.True(t, topo.IsWarmingUp(), "a report through a node being unregistered counted")

	topo.UnRegisterDataNode(leaving)
	topo.NoteWarmupReport(topo.WarmupTerm(), leaving, WarmupVolumes|WarmupEcShards)
	require.True(t, topo.IsWarmingUp(), "a report through a node unregistered since counted")

	topo.NoteWarmupReport(topo.WarmupTerm(), reporter(t, topo, "10.0.0.1:8080"), WarmupVolumes|WarmupEcShards)
	require.False(t, topo.IsWarmingUp(), "a report through the node registered afresh did not count")
}

// A report counts only for the warm-up of the leader change its lists were
// applied under: lists applied before a leader change and noted after it do
// not end the next warm-up.
func TestWarmupIgnoresAReportAppliedBeforeTheLeaderChange(t *testing.T) {
	topo := newWarmingUpTopology(t)
	applied := topo.WarmupTerm()
	topo.SetLastLeaderChangeTime(time.Now())
	topo.ExpectWarmupReports(topo.WarmupTerm(), []string{"10.0.0.1:8080"})

	topo.NoteWarmupReport(applied, reporter(t, topo, "10.0.0.1:8080"), WarmupVolumes|WarmupEcShards)
	require.True(t, topo.IsWarmingUp(), "lists applied before the leader change ended the next warm-up")
}

// An early end leaves the warm-up window itself in place, for the answers that
// servers the warm-up did not wait for could still change.
func TestWarmupEndedEarlyStaysInItsWindow(t *testing.T) {
	topo := newWarmingUpTopology(t)
	topo.ExpectWarmupReports(topo.WarmupTerm(), []string{"10.0.0.1:8080"})
	topo.NoteWarmupReport(topo.WarmupTerm(), reporter(t, topo, "10.0.0.1:8080"), WarmupVolumes|WarmupEcShards)

	require.False(t, topo.IsWarmingUp())
	require.Zero(t, topo.RemainingWarmupDuration())
	require.True(t, topo.InWarmupWindow())
	require.Positive(t, topo.RemainingWarmupWindow())
}

// A volume server that left may be restarting, and so may one that a new leader
// never heard of, but only for as long as a restart takes.
func TestMayMissServersForAsLongAsARestartTakes(t *testing.T) {
	topo := NewTopology("test", sequence.NewMemorySequencer(), 1<<20, 5, false)
	require.False(t, topo.MayMissServers())

	topo.UnRegisterDataNode(reporter(t, topo, "10.0.0.1:8080"))
	require.True(t, topo.MayMissServers())
	topo.lastServerLeft.Store(time.Now().Add(-serverRestartGrace).UnixNano())
	require.False(t, topo.MayMissServers())

	topo.SetLastLeaderChangeTime(time.Now())
	require.True(t, topo.MayMissServers())
	topo.SetLastLeaderChangeTime(time.Now().Add(-serverRestartGrace))
	require.False(t, topo.MayMissServers())
}

func TestWarmedUpOnceAWarmupIsOver(t *testing.T) {
	topo := newWarmingUpTopology(t)
	require.False(t, topo.WarmedUp(), "while warming up")
	topo.ExpectWarmupReports(topo.WarmupTerm(), []string{"10.0.0.1:8080"})
	topo.NoteWarmupReport(topo.WarmupTerm(), reporter(t, topo, "10.0.0.1:8080"), WarmupVolumes|WarmupEcShards)
	require.True(t, topo.WarmedUp(), "after an early end")

	topo.SetLastLeaderChangeTime(time.Now())
	require.False(t, topo.WarmedUp(), "after another leader change")
	topo.SetLastLeaderChangeTime(time.Now().Add(-topo.WarmupDuration()))
	require.True(t, topo.WarmedUp(), "after the window")
}

// A leader that knew no volumes does not warm up, but servers that hold some
// may still report to it, such as after the masters lost their state.
func TestWarmedUpOnlyAfterTheWindowWithoutKnownVolumes(t *testing.T) {
	topo := NewTopology("test", sequence.NewMemorySequencer(), 1<<20, 5, false)
	require.False(t, topo.WarmedUp(), "before any leader change")
	topo.SetLastLeaderChangeTime(time.Now())
	require.False(t, topo.IsWarmingUp())
	require.False(t, topo.WarmedUp(), "within the window")
	topo.SetLastLeaderChangeTime(time.Now().Add(-topo.WarmupDuration()))
	require.True(t, topo.WarmedUp(), "after the window")
}
