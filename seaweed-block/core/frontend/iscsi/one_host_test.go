package iscsi_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

var (
	hostA = loginOptions{InitiatorName: "iqn.2026-04.example.host:a"}
	hostB = loginOptions{InitiatorName: "iqn.2026-04.example.host:b"}
)

func oneHost(c *iscsi.TargetConfig) { c.OneHost = true }

// wantRefused wants a login refused with the status after which an initiator tries
// again.
func wantRefused(t *testing.T, addr string, host loginOptions, when string) {
	t.Helper()
	cli := dialAndRequestLogin(t, addr, host)
	defer cli.conn.Close()
	p, err := iscsi.ReadPDU(cli.conn)
	if err != nil {
		t.Fatalf("the login of %s %s: %v", host.InitiatorName, when, err)
	}
	if c, d := p.LoginStatusClass(), p.LoginStatusDetail(); c != 0x03 || d != 0x01 || p.LoginTransit() || len(p.DataSegment) > 0 {
		t.Fatalf("the login of %s %s: status 0x%02x%02x, transit %v, data %q; want only status 0x0301", host.InitiatorName, when, c, d, p.LoginTransit(), p.DataSegment)
	}
	wantCutOff(t, cli, "a refused login")
}

// logInOnceFree logs host in as an initiator does: refused, it tries again.
func logInOnceFree(ctx context.Context, t *testing.T, addr string, host loginOptions) *testClient {
	t.Helper()
	var in *testClient
	if err := waits.Poll(ctx, "the login of "+host.InitiatorName, 20*time.Millisecond, func(context.Context) (bool, error) {
		cli := dialAndRequestLogin(t, addr, host)
		p, err := iscsi.ReadPDU(cli.conn)
		if err != nil || p.LoginStatusClass() != iscsi.LoginStatusSuccess {
			_ = cli.conn.Close()
			return false, err
		}
		cli.statSN, in = p.StatSN(), cli
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	return in
}

// While a host has a session, another host is refused and the first one goes on. The
// first one may log in again, and anybody may ask for the targets.
func TestASecondHostIsRefusedWhileTheFirstHasTheVolume(t *testing.T) {
	_, addr, b, ctx := startFirstWriteTarget(t, true, oneHost)
	b.gate.Release()
	wantWrite := func(cli *testClient, whose string) {
		t.Helper()
		status, _ := cli.scsiCmd(t, writeCDB10(0, 1), make([]byte, 512), 0)
		expectGood(t, status, "a write of "+whose)
	}

	first := dialAndLoginOpts(t, addr, hostA)
	second := dialAndLoginOpts(t, addr, hostA) // another session, with an ISID of its own
	wantRefused(t, addr, hostB, "while the first host has two sessions")
	wantWrite(first, "the first session")
	wantWrite(second, "the second session")
	dialAndLoginOpts(t, addr, loginOptions{InitiatorName: hostB.InitiatorName, SessionType: iscsi.SessionTypeDiscovery}).logout(t)

	first.logout(t)
	wantRefused(t, addr, hostB, "while the first host has one session left")
	wantWrite(second, "the second session")
	second.logout(t)

	next := logInOnceFree(ctx, t, addr, hostB)
	wantWrite(next, "the second host")
	wantRefused(t, addr, hostA, "once the second host has the volume")
	next.logout(t)
}

// A host whose connection is lost has the volume until its last command has left the
// backend. So none of its writes lands after one of the next host.
func TestTheNextHostComesAfterTheLastCommandOfTheOneBefore(t *testing.T) {
	_, addr, b, ctx := startFirstWriteTarget(t, false, oneHost)
	first := dialAndLoginOpts(t, addr, hostA)
	sendWrite(t, first, 0, bytes.Repeat([]byte("a"), 512))
	if err := b.gate.Arrived(ctx, "the write of the first host reaches the backend"); err != nil {
		t.Fatal(err)
	}
	_ = first.conn.Close()
	wantRefused(t, addr, hostB, "while the write runs")
	b.gate.Release()

	next := logInOnceFree(ctx, t, addr, hostB)
	want := bytes.Repeat([]byte("b"), 512)
	status, _ := next.scsiCmd(t, writeCDB10(0, 1), want, 0)
	expectGood(t, status, "a write of the next host")
	status, got := next.scsiCmd(t, readCDB10(0, 1), nil, 512)
	expectGood(t, status, "a read of the next host")
	if !bytes.Equal(got, want) {
		t.Errorf("the block reads %.4q, the acknowledged write was %.4q", got, want)
	}
	next.logout(t)
}
