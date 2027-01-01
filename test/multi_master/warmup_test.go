package multi_master

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The default heartbeat interval times topology.WarmupPulseMultiplier.
const warmupWindow = 15 * time.Second

// Masters restarted one after the other leave no master that followed the
// leader for a whole warm-up window. The next leader still hands out file ids
// as soon as the volume servers are back.
func TestRestartedMasterLeadsWithoutTheWholeWarmup(t *testing.T) {
	mc := StartMasterCluster(t)
	mc.StartVolumeServer()
	leader, leaderAddr := mc.FindLeader()
	require.Eventually(t, func() bool { return mc.Assign(leader) == nil }, waitTimeout, waitTick)
	time.Sleep(warmupWindow) // the leader's own

	for i := range 3 {
		if i == leader {
			continue
		}
		mc.StopNode(i)
		mc.StartNode(i)
		require.NoError(t, mc.WaitForNodeReady(i, waitTimeout))
	}
	time.Sleep(3 * time.Second) // to connect to the leader
	_, stillLeads := mc.FindLeader()
	require.Equal(t, leaderAddr, stillLeads, "test setup: the leader changed")

	mc.StopNode(leader)
	next, _, err := mc.WaitForNewLeader(leaderAddr, leaderElectionTimeout)
	require.NoError(t, err)
	elected := time.Now()
	require.Eventually(t, func() bool { err = mc.Assign(next); return err == nil }, 2*warmupWindow, waitTick)
	took := time.Since(elected)
	t.Logf("node %d led, then node %d, which assigned %v after it was elected", leader, next, took)
	require.Less(t, took, warmupWindow*2/3)
}
