package iscsi_test

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

const portalTestTarget = "iqn.2026-04.example.v3:v1"

func servePortal(t *testing.T, ln net.Listener, locate func(target string) (string, bool)) string {
	t.Helper()
	served := make(chan struct{})
	go func() {
		defer close(served)
		(&iscsi.Portal{Locate: locate}).Serve(ln)
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-served
	})
	return ln.Addr().String()
}

func loginAtPortal(t *testing.T, addr string, opts loginOptions) *iscsi.PDU {
	t.Helper()
	cli := dialAndRequestLogin(t, addr, opts)
	defer cli.conn.Close()
	resp, err := iscsi.ReadPDU(cli.conn)
	if err != nil {
		t.Fatalf("read the answer to the login: %v", err)
	}
	if resp.Opcode() != iscsi.OpLoginResp || resp.InitiatorTaskTag() != 1 || resp.LoginTransit() {
		t.Fatalf("answer to the login: %s, ITT %d, transit %v", iscsi.OpcodeName(resp.Opcode()), resp.InitiatorTaskTag(), resp.LoginTransit())
	}
	return resp
}

// A failover moves the volume to another target. The initiator keeps the
// address of the portal, and each login there leads to the target of that time.
func TestPortalLeadsToTheTargetOfThatTime(t *testing.T) {
	var at atomic.Value
	portal := servePortal(t, waits.Listen(t), func(target string) (string, bool) {
		return at.Load().(string), target == portalTestTarget
	})
	for range 2 {
		tg, addr := startTarget(t, iscsi.TargetConfig{
			Provider: testback.NewStaticProvider(testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})),
			Logger:   log.New(io.Discard, "", 0),
		})
		at.Store(addr)
		resp := loginAtPortal(t, portal, loginOptions{})
		if resp.LoginStatusClass() != iscsi.LoginStatusRedirect || resp.LoginStatusDetail() != iscsi.LoginDetailMovedTemporarily {
			t.Fatalf("status %#x/%#x, want target moved temporarily", resp.LoginStatusClass(), resp.LoginStatusDetail())
		}
		params, err := iscsi.ParseParams(resp.DataSegment)
		if err != nil {
			t.Fatal(err)
		}
		sentTo, _ := params.Get("TargetAddress")
		if sentTo != addr {
			t.Fatalf("sent to %q, the target is at %q", sentTo, addr)
		}
		cli := dialAndLogin(t, sentTo)
		status, _ := cli.scsiCmd(t, [16]byte{iscsi.ScsiTestUnitReady}, nil, 0)
		expectGood(t, status, "TEST UNIT READY at the target")
		cli.logout(t)
		_ = tg.Close()
	}
}

// Only an address that takes a connection now is given out: an initiator that
// is sent to a host without power tries it for minutes. In the other cases the
// status tells whether it is any use to come again.
func TestPortalAnswersWhenThereIsNoTargetToNameNow(t *testing.T) {
	gone := waits.Listen(t)
	_ = gone.Close()
	for _, tc := range []struct {
		name          string
		opts          loginOptions
		addr          string
		class, detail uint8
	}{
		{"no primary", loginOptions{}, "", iscsi.LoginStatusTargetErr, iscsi.LoginDetailUnavailable},
		{"the primary does not answer", loginOptions{}, gone.Addr().String(), iscsi.LoginStatusTargetErr, iscsi.LoginDetailUnavailable},
		{"no such volume", loginOptions{TargetName: "iqn.2026-04.example.v3:v2"}, "", iscsi.LoginStatusInitiatorErr, iscsi.LoginDetailNotFound},
		{"discovery", loginOptions{SessionType: iscsi.SessionTypeDiscovery}, "", iscsi.LoginStatusInitiatorErr, iscsi.LoginDetailSessionType},
		{"no target name", loginOptions{SessionType: "neither"}, "", iscsi.LoginStatusInitiatorErr, iscsi.LoginDetailMissingParam},
	} {
		t.Run(tc.name, func(t *testing.T) {
			portal := servePortal(t, waits.Listen(t), func(target string) (string, bool) { return tc.addr, target == portalTestTarget })
			resp := loginAtPortal(t, portal, tc.opts)
			if resp.LoginStatusClass() != tc.class || resp.LoginStatusDetail() != tc.detail || len(resp.DataSegment) != 0 {
				t.Errorf("status %#x/%#x with %d bytes, want %#x/%#x with none",
					resp.LoginStatusClass(), resp.LoginStatusDetail(), len(resp.DataSegment), tc.class, tc.detail)
			}
		})
	}
}

type failsOnceListener struct {
	net.Listener
	failed atomic.Bool
}

func (l *failsOnceListener) Accept() (net.Conn, error) {
	if l.failed.CompareAndSwap(false, true) {
		return nil, syscall.EMFILE
	}
	return l.Listener.Accept()
}

// The portal is there for every volume, so nothing that one connection does
// may end it, and neither may a lack of file descriptors.
func TestPortalGoesOnAfterAnErrorAndAfterABadLogin(t *testing.T) {
	portal := servePortal(t, &failsOnceListener{Listener: waits.Listen(t)}, func(string) (string, bool) { return "", true })

	tooLong := &iscsi.PDU{}
	tooLong.SetOpcode(iscsi.OpLoginReq)
	tooLong.SetDataSegmentLength(iscsi.MaxDataSegmentLength)
	command := &iscsi.PDU{}
	command.SetOpcode(iscsi.OpSCSICmd)
	for name, req := range map[string]*iscsi.PDU{"a login with 8 MiB of text": tooLong, "a command": command} {
		cli := dialAndRequestLogin(t, portal, loginOptions{}) // the first login has its answer
		if _, err := iscsi.ReadPDU(cli.conn); err != nil {
			t.Fatal(err)
		}
		_ = cli.conn.Close()
		conn, err := net.Dial("tcp", portal)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Write(req.BHS[:]); err != nil {
			t.Fatal(err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second)) // the portal waits longer for the rest of a login
		if p, err := iscsi.ReadPDU(conn); !errors.Is(err, io.EOF) {
			t.Errorf("%s: got %v, error %v; want the end of the connection at once", name, p, err)
		}
		_ = conn.Close()
	}
	if resp := loginAtPortal(t, portal, loginOptions{}); resp.LoginStatusClass() != iscsi.LoginStatusTargetErr {
		t.Errorf("status class %#x after the bad ones", resp.LoginStatusClass())
	}
}

// Nobody can keep the other hosts out by connecting and sending nothing.
func TestPortalAnswersWhileOtherConnectionsSendNothing(t *testing.T) {
	portal := servePortal(t, waits.Listen(t), func(string) (string, bool) { return "", true })
	for range 300 { // more than it keeps open
		conn, err := net.Dial("tcp", portal)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
	}
	if resp := loginAtPortal(t, portal, loginOptions{}); resp.LoginStatusClass() != iscsi.LoginStatusTargetErr {
		t.Errorf("status class %#x", resp.LoginStatusClass())
	}
}

// A login that still waits for its answer stays open, however many others came
// and had theirs since.
func TestPortalKeepsALoginThatWaitsWhileOthersHaveTheirAnswer(t *testing.T) {
	const slow = "iqn.2026-04.example.v3:slow"
	asked := waits.NewGate(t)
	portal := servePortal(t, waits.Listen(t), func(target string) (string, bool) {
		if target == slow {
			asked.Arrive()
		}
		return "", true
	})
	ctx, cancel := waits.Deadline(t, t.Context(), 30*time.Second)
	defer cancel()
	cli := dialAndRequestLogin(t, portal, loginOptions{TargetName: slow})
	defer cli.conn.Close()
	if err := asked.Arrived(ctx, "the login that waits"); err != nil {
		t.Fatal(err)
	}
	for range 300 { // more than it keeps open
		loginAtPortal(t, portal, loginOptions{})
	}
	asked.Release()
	if _, err := iscsi.ReadPDU(cli.conn); err != nil {
		t.Errorf("the login that waited: %v", err)
	}
}

// Locate waits while blockmaster writes its store. Logins that come then do not
// pile up behind it, and the portal answers again when the write is done.
func TestPortalBoundsTheLoginsThatWaitForTheirAddress(t *testing.T) {
	const most = 256
	var waiting atomic.Int32
	written := make(chan struct{})
	portal := servePortal(t, waits.Listen(t), func(string) (string, bool) {
		waiting.Add(1)
		<-written
		return "", true
	})
	ctx, cancel := waits.Deadline(t, t.Context(), 30*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(written) })
	defer release()
	for range most + 44 {
		defer dialAndRequestLogin(t, portal, loginOptions{}).conn.Close()
	}
	if err := waits.Poll(ctx, "as many logins as the portal takes", time.Millisecond, func(context.Context) (bool, error) {
		return waiting.Load() >= most, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := waits.Absent(ctx, "one login more", 200*time.Millisecond, func() bool { return waiting.Load() > most }); err != nil {
		t.Error(err)
	}
	release()
	if resp := loginAtPortal(t, portal, loginOptions{}); resp.LoginStatusClass() != iscsi.LoginStatusTargetErr {
		t.Errorf("status class %#x after the write", resp.LoginStatusClass())
	}
}
