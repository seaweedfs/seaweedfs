package iscsi_test

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

func waitSessions(t *testing.T, got func() int, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for got() != want && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := got(); n != want {
		t.Fatalf("NormalSessions = %d; want %d", n, want)
	}
}

// NormalSessions counts the initiators connected now: Normal sessions past
// login, down again at logout or a dropped connection; a Discovery session
// does not count.
func TestTargetNormalSessionsFollowsLogins(t *testing.T) {
	rec := testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})
	tg := iscsi.NewTarget(iscsi.TargetConfig{
		Listen:   "127.0.0.1:0",
		IQN:      "iqn.2026-04.example.v3:v1",
		VolumeID: "v1",
		Provider: testback.NewStaticProvider(rec),
	})
	addr, err := tg.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tg.Close() })
	waitSessions(t, tg.NormalSessions, 0)
	disc := dialAndLoginOpts(t, addr, loginOptions{SessionType: iscsi.SessionTypeDiscovery})
	normal := dialAndLogin(t, addr)
	waitSessions(t, tg.NormalSessions, 1) // the Discovery session is not a guest
	dropped := dialAndLogin(t, addr)
	waitSessions(t, tg.NormalSessions, 2)
	_ = dropped.conn.Close() // no logout: the connection just goes away
	waitSessions(t, tg.NormalSessions, 1)
	normal.logout(t)
	waitSessions(t, tg.NormalSessions, 0)
	disc.logout(t)
}
