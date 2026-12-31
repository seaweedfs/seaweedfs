// Ownership: sw regression test (architect residual-risk note,
// 2026-04-21 round-9): Discovery sessions must NOT depend on
// frontend.Provider readiness. A volume whose adapter projection
// is non-Healthy (Provider.Open would block on ErrNotReady) must
// still answer `iscsiadm -m discovery`.
package iscsi_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// neverReadyProvider: every Provider.Open call blocks until
// ctx expires, then returns ErrNotReady. Simulates a volume
// whose adapter projection never reaches Healthy. If the
// target opens the backend BEFORE login (the old behavior),
// Discovery hangs. With the residual-risk fix, Discovery
// succeeds without touching the provider.
type neverReadyProvider struct {
	opens atomic.Int32
}

func (p *neverReadyProvider) Open(ctx context.Context, _ string) (frontend.Backend, error) {
	p.opens.Add(1)
	<-ctx.Done()
	return nil, frontend.ErrNotReady
}

// TestT2Route_ISCSI_DiscoveryDoesNotDependOnBackendReady —
// Discovery session completes end-to-end (login + SendTargets +
// logout) even though Provider.Open would never return.
// Provider must NEVER be dialed during the Discovery flow.
func TestT2Route_ISCSI_DiscoveryDoesNotDependOnBackendReady(t *testing.T) {
	prov := &neverReadyProvider{}
	tg := iscsi.NewTarget(iscsi.TargetConfig{
		Listen:   "127.0.0.1:0",
		IQN:      "iqn.2026-04.example.v3:v1",
		VolumeID: "v1",
		Provider: prov,
	})
	addr, err := tg.Start()
	if err != nil {
		t.Fatalf("target Start: %v", err)
	}
	defer tg.Close()

	done := make(chan error, 1)
	go func() {
		done <- runDiscoveryExchange(t, addr)
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Discovery failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Discovery did not complete within 5s — Provider.Open likely gating login path")
	}

	if got := prov.opens.Load(); got != 0 {
		t.Fatalf("Provider.Open called %d times during Discovery; must be 0", got)
	}
}

// runDiscoveryExchange drives a Discovery-type login, issues
// Text/SendTargets=All, asserts the response carries the IQN,
// and logs out. Returns error on any wire/state problem.
func runDiscoveryExchange(t *testing.T, addr string) error {
	cli := dialAndLoginOpts(t, addr, loginOptions{
		SessionType: iscsi.SessionTypeDiscovery,
	})
	defer func() { _ = cli.conn.Close() }()

	req := &iscsi.PDU{}
	req.SetOpcode(iscsi.OpTextReq)
	req.SetOpSpecific1(iscsi.FlagF)
	req.SetInitiatorTaskTag(cli.itt)
	cli.itt++
	req.SetCmdSN(cli.cmdSN)
	cli.cmdSN++
	p := iscsi.NewParams()
	p.Set("SendTargets", "All")
	req.DataSegment = p.Encode()
	if err := iscsi.WritePDU(cli.conn, req); err != nil {
		return err
	}
	_ = cli.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	resp, err := iscsi.ReadPDU(cli.conn)
	if err != nil {
		return err
	}
	if resp.Opcode() != iscsi.OpTextResp {
		return errors.New("not TextResp")
	}
	if !bytes.Contains(resp.DataSegment, []byte("TargetName=iqn.2026-04.example.v3:v1")) {
		return errors.New("SendTargets missing IQN")
	}
	return nil
}

// openOnRelease: Open waits for the gate, and then returns the backend, or
// ErrNotReady without one.
type openOnRelease struct {
	gate    *waits.Gate
	backend frontend.Backend
}

func (p *openOnRelease) Open(context.Context, string) (frontend.Backend, error) {
	p.gate.Arrive()
	if p.backend == nil {
		return nil, frontend.ErrNotReady
	}
	return p.backend, nil
}

// A Normal login has its last answer once the volume is open. If the volume
// does not open, the connection ends without that answer: an initiator that
// was told that it is in would send its commands, and count a failed try for
// each of them. Discovery goes on meanwhile.
func TestT2Route_ISCSI_NormalLoginEndsWithTheOpenOfTheVolume(t *testing.T) {
	for name, backend := range map[string]frontend.Backend{
		"it opens":        testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}),
		"it is not ready": nil,
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
			defer cancel()
			prov := &openOnRelease{gate: waits.NewGate(t), backend: backend}
			tg, addr := startTarget(t, iscsi.TargetConfig{Provider: prov})
			defer tg.Close()
			defer prov.gate.Release()

			cli := dialAndRequestLogin(t, addr, loginOptions{})
			defer func() { _ = cli.conn.Close() }()
			var answered atomic.Bool
			login := make(chan error, 1)
			go func() {
				resp, err := iscsi.ReadPDU(cli.conn)
				answered.Store(true)
				if err == nil && (resp.Opcode() != iscsi.OpLoginResp || resp.LoginStatusClass() != iscsi.LoginStatusSuccess) {
					err = errors.New("not the success of a login")
				}
				login <- err
			}()
			if err := prov.gate.Arrived(ctx, "the open of the volume"); err != nil {
				t.Fatal(err)
			}
			if err := waits.Absent(ctx, "an answer before the volume is open", 100*time.Millisecond, answered.Load); err != nil {
				t.Error(err)
			}
			if err := runDiscoveryExchange(t, addr); err != nil {
				t.Errorf("a discovery meanwhile: %v", err)
			}
			prov.gate.Release()
			err, waitErr := waits.Recv(ctx, "the end of the login", login)
			if waitErr != nil {
				t.Fatal(waitErr)
			}
			if backend != nil && err != nil {
				t.Errorf("the login failed: %v", err)
			}
			if backend == nil && !errors.Is(err, io.EOF) {
				t.Errorf("the login ended with %v, want the end of the connection", err)
			}
		})
	}
}
