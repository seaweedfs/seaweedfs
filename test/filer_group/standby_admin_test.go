package filer_group

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Of two admin servers one schedules the jobs, with the workers. When it is
// gone, the other does.
func TestStandbyAdmin(t *testing.T) {
	c := startCluster(t, nil, "east")
	first := c.startAdminServer("admin")
	waitScheduling(t, c, "admin")
	second := c.startAdminServer("admin1")
	require.Eventually(t, func() bool {
		return strings.Contains(c.ask("admin1", "/api/plugin/status"), `"scheduled_by":"admin server `)
	}, time.Minute, 100*time.Millisecond, "admin1 does not stand by: %s", c.logTail("admin1"))

	c.startWorker("worker", "admin")
	c.startWorker("worker1", "admin1")
	require.Eventually(t, func() bool { return strings.Contains(c.workersOf("admin"), "vacuum") }, time.Minute, 100*time.Millisecond)
	require.Eventually(t, func() bool { return strings.Contains(c.logTail("worker1"), "is on standby") }, time.Minute, 100*time.Millisecond)
	require.NotContains(t, c.workersOf("admin1"), "vacuum")

	require.NoError(t, first.cmd.Process.Kill())
	waitScheduling(t, c, "admin1")
	require.Eventually(t, func() bool { return strings.Contains(c.workersOf("admin1"), "vacuum") }, time.Minute, 100*time.Millisecond,
		"the worker did not get to the admin server that took over: %s", c.logTail("worker1"))

	// Without the master nobody can tell this one that another took over.
	require.NoError(t, c.masterServer.cmd.Process.Kill())
	require.Eventually(t, func() bool { return strings.Contains(c.ask("admin1", "/api/plugin/status"), `"scheduling":false`) },
		20*time.Second, 100*time.Millisecond, "admin1 schedules after its lease ended")
	require.NoError(t, second.cmd.Process.Kill()) // it would wait for the master
}

func waitScheduling(t *testing.T, c *cluster, admin string) {
	t.Helper()
	require.Eventually(t, func() bool { return strings.Contains(c.ask(admin, "/api/plugin/status"), `"scheduling":true`) },
		time.Minute, 100*time.Millisecond, "%s does not schedule: %s", admin, c.logTail(admin))
}
