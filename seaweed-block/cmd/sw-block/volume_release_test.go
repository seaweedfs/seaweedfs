package main

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/host/master"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// fakeLeaseMaster is the master's lease record for vol-a (replica r3 of
// server s7 at epoch 3) and a holder behind it. ack: "renewal" records the
// holder's clean release when the revoke lands (its next renewal); "never"
// leaves the revocation unanswered.
type fakeLeaseMaster struct {
	mu        sync.Mutex
	epoch     uint64
	replica   string
	revoking  bool
	acked     bool
	validNs   int64
	ack       string
	revokeErr error
	queryErr  error
	revokes   []string
	noBinding bool
	noLease   bool
	// stall: "query" (every read), "revoke", or "poll" (reads after the
	// revoke): the call blocks until its context ends.
	stall string
}

func newFakeLeaseMaster(t *testing.T) *fakeLeaseMaster {
	m := &fakeLeaseMaster{epoch: 3, replica: "r3", validNs: int64(time.Second), ack: "renewal"}
	oldQ, oldR, oldS, oldSetup := releaseQuery, workspaceRevoke, volumeReleaseSlack, volumeReleaseSetup
	releaseQuery = func(ctx context.Context, _ string, volume string) (*control.WorkspaceStatus, error) {
		m.mu.Lock()
		if m.stall == "query" || (m.stall == "poll" && len(m.revokes) > 0) {
			m.mu.Unlock()
			<-ctx.Done()
			return nil, ctx.Err()
		}
		defer m.mu.Unlock()
		if m.queryErr != nil {
			return nil, m.queryErr
		}
		if m.noLease {
			return &control.WorkspaceStatus{}, nil
		}
		ws := &control.WorkspaceStatus{Lease: &control.WorkspaceLeaseFact{VolumeId: volume, ReplicaId: m.replica, Epoch: m.epoch, ValidForNs: m.validNs, Revoking: m.revoking}}
		ws.CurrentHolder = &control.WorkspaceIdentity{VolumeId: volume, ServerId: "s7", ReplicaId: m.replica, Epoch: m.epoch}
		ws.Bindings = []*control.WorkspaceBinding{{VolumeId: volume, ServerId: "s7", DataAddr: "10.0.0.7:9201", CtrlAddr: "10.0.0.7:9202"}}
		if m.noBinding {
			ws.Bindings = nil
		}
		if m.acked {
			// The master's own projection of the ACK its holder recorded
			// (AckWorkspaceRevoked keeps Holder as "<server>/<replica>").
			ws.RevocationAck = master.RevocationAckFact(volume, &authority.WorkspaceRevokeAck{ReplicaID: m.replica, Epoch: m.epoch, Holder: "s7/" + m.replica})
		}
		return ws, nil
	}
	workspaceRevoke = func(ctx context.Context, _ string, id *control.WorkspaceIdentity) (*control.WorkspaceLeaseFact, error) {
		m.mu.Lock()
		if m.stall == "revoke" {
			m.mu.Unlock()
			<-ctx.Done()
			return nil, ctx.Err()
		}
		defer m.mu.Unlock()
		m.revokes = append(m.revokes, id.GetServerId()+"/"+id.GetReplicaId()+"@"+itoa(id.GetEpoch()))
		if m.revokeErr != nil {
			return nil, m.revokeErr
		}
		m.revoking = true
		if m.ack == "renewal" {
			m.acked = true
		}
		return &control.WorkspaceLeaseFact{VolumeId: id.GetVolumeId(), ReplicaId: m.replica, Epoch: m.epoch, ValidForNs: m.validNs, Revoking: true}, nil
	}
	volumeReleaseSlack, volumeReleaseSetup = 50*time.Millisecond, 200*time.Millisecond
	t.Cleanup(func() {
		releaseQuery, workspaceRevoke, volumeReleaseSlack, volumeReleaseSetup = oldQ, oldR, oldS, oldSetup
	})
	return m
}

func itoa(n uint64) string { return strconv.FormatUint(n, 10) }

// saysReleased reports whether the stop printed the released line.
func saysReleased(out string) bool {
	for _, l := range strings.Split(out, "\n") {
		if strings.HasPrefix(l, "released:") {
			return true
		}
	}
	return false
}

func (m *fakeLeaseMaster) set(f func(m *fakeLeaseMaster)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	f(m)
}

func (m *fakeLeaseMaster) revoked() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.revokes...)
}

// A stop of a walstore-chunk volume revokes the running holder's own epoch
// after its cut and waits for the master's recorded release before the
// unit stops; only then it says released (what cluster status reads as
// stopped). A rerun reads the record and answers released again.
func TestVolumeStopReleasesTheLeaseBeforeTheUnitStops(t *testing.T) {
	h, env := startedHost(t, true)
	code, out, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
	if code != 0 {
		t.Fatalf("stop: %d %s %s", code, out, errs)
	}
	if got := h.lease.revoked(); len(got) != 1 || got[0] != "s7/r3@3" {
		t.Fatalf("revokes %v, want the holder's own s7/r3@3", got)
	}
	for _, want := range []string{"+ cut", "+ release s7/r3@3", "released: the master recorded s7/r3@3's clean release", "+ systemctl stop"} {
		if !strings.Contains(out, want) {
			t.Fatalf("stop output lacks %q:\n%s", want, out)
		}
	}
	if !(strings.Index(out, "+ cut") < strings.Index(out, "+ release") && strings.Index(out, "released:") < strings.Index(out, "+ systemctl stop")) {
		t.Fatalf("not cut, release, then unit stop:\n%s", out)
	}
	code, out, _ = runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
	if code != 0 || !strings.Contains(out, "not running") || !saysReleased(out) || len(h.lease.revoked()) != 1 {
		t.Fatalf("rerun after the release: %d %s (revokes %v)", code, out, h.lease.revoked())
	}
}

// Released is only the master's recorded ACK. A revocation the holder never
// acknowledges (whatever the unit's exit status: 0, or 75 then 79 at its
// restart) is "not released", the unit still stops, and the exit is not 0.
// A rerun with the holder gone reads the record and gives a final answer,
// never "run again".
func TestVolumeStopNeverSaysReleasedWithoutTheRecordedAck(t *testing.T) {
	h, env := startedHost(t, true)
	h.lease.set(func(m *fakeLeaseMaster) { m.ack, m.validNs = "never", int64(50*time.Millisecond) })
	code, out, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
	if code == 0 || saysReleased(out) || !strings.Contains(out, "release not confirmed: the master showed no recorded release of r3@3 within one lease") {
		t.Fatalf("an unacknowledged revocation: %d\n%s", code, out)
	}
	if h.called("stop sw-blockvolume@vol-a.service") != 1 {
		t.Fatalf("the unit was not stopped: %v", h.calls)
	}
	// The holder is gone; the lease is still valid: it ends at its barrier.
	code, out, _ = runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
	if code == 0 || !strings.Contains(out, "not released: the unit is stopped and its holder did not release vol-a's lease") || strings.Contains(out, "run again") {
		t.Fatalf("rerun, lease valid: %d\n%s", code, out)
	}
	// The lease ran out while revoking: no release can be recorded at this epoch.
	h.lease.set(func(m *fakeLeaseMaster) { m.validNs = 0 })
	code, out, _ = runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
	if code == 0 || !strings.Contains(out, "lease ended without a clean release; volume start checks the current owner and refuses this revoked epoch") || strings.Contains(out, "run again") {
		t.Fatalf("rerun, lease ended: %d\n%s", code, out)
	}
	if got := h.lease.revoked(); len(got) != 1 {
		t.Fatalf("a rerun with the holder gone revoked again: %v", got)
	}
}

// A volume whose line moved (another epoch than the running holder's) is
// not revoked; a refused revoke or an unreadable record is "not released";
// a walstore volume (no lease) is stopped as before, without the master.
func TestVolumeStopReleaseRefusalsAndWalstore(t *testing.T) {
	t.Run("moved", func(t *testing.T) {
		h, env := startedHost(t, true)
		h.lease.set(func(m *fakeLeaseMaster) { m.epoch = 4 })
		code, out, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
		if code == 0 || !strings.Contains(out, "not released: vol-a moved (the master's line is r3@4)") || len(h.lease.revoked()) != 0 {
			t.Fatalf("moved: %d %s (revokes %v)", code, out, h.lease.revoked())
		}
	})
	t.Run("revoke refused", func(t *testing.T) {
		h, env := startedHost(t, true)
		h.lease.set(func(m *fakeLeaseMaster) { m.revokeErr = errors.New("workspace revoke: no matching lease") })
		code, out, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
		if code == 0 || !strings.Contains(out, "release not confirmed: the revoke was refused or not answered") || saysReleased(out) {
			t.Fatalf("refused: %d %s", code, out)
		}
	})
	t.Run("record unreadable", func(t *testing.T) {
		h, env := startedHost(t, true)
		h.lease.set(func(m *fakeLeaseMaster) { m.queryErr = errors.New("connection refused") })
		code, out, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
		if code == 0 || !strings.Contains(out, "release not confirmed: the master's lease record could not be read") || len(h.lease.revoked()) != 0 {
			t.Fatalf("unreadable: %d %s", code, out)
		}
	})
	t.Run("walstore", func(t *testing.T) {
		h, env := startedHost(t, false)
		h.lease.set(func(m *fakeLeaseMaster) { m.queryErr = errors.New("must not be asked") })
		code, out, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
		if code != 0 || strings.Contains(out, "release") || len(h.lease.revoked()) != 0 {
			t.Fatalf("walstore: %d %s", code, out)
		}
	})
}

// Every release call is bounded: a master that stalls the first read, the
// revoke or a later read ends the release unconfirmed within its bound
// (never released), and the unit still stops.
func TestVolumeStopReleaseIsBoundedWhenTheMasterStalls(t *testing.T) {
	for stall, want := range map[string]string{
		"query":  "release not confirmed: the master's lease record could not be read",
		"revoke": "release not confirmed: the revoke was refused or not answered",
		"poll":   "release not confirmed: the master showed no recorded release of r3@3 within one lease",
	} {
		t.Run(stall, func(t *testing.T) {
			h, env := startedHost(t, true)
			h.lease.set(func(m *fakeLeaseMaster) { m.stall, m.ack, m.validNs = stall, "never", int64(100*time.Millisecond) })
			start := time.Now()
			code, out, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
			if took := time.Since(start); took > 5*time.Second {
				t.Fatalf("stall %s held the stop %s", stall, took)
			}
			if code == 0 || saysReleased(out) || !strings.Contains(out, want) || h.called("stop sw-blockvolume@vol-a.service") != 1 {
				t.Fatalf("stall %s: %d %s (calls %v)", stall, code, out, h.calls)
			}
		})
	}
}

// A running unit whose holder's status cannot be read is not reported as an
// absent holder: the release is unknown, and nothing is revoked.
func TestVolumeStopUnreadableHolderStatusIsUnknown(t *testing.T) {
	h, env := startedHost(t, true)
	h.name = "vol-other" // /status names another volume
	code, out, _ := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second, NoCut: true})
	if code == 0 || !strings.Contains(out, "release not confirmed: the running holder's status could not be read") || strings.Contains(out, "is not running") || len(h.lease.revoked()) != 0 {
		t.Fatalf("unreadable holder status: %d %s (revokes %v)", code, out, h.lease.revoked())
	}
}

func TestVolumeStopWithoutBindingKeepsTheLegacyMode(t *testing.T) {
	h, env := startedHost(t, true)
	h.lease.set(func(m *fakeLeaseMaster) { m.noBinding = true })
	code, out, errs := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
	if code != 0 || len(h.lease.revoked()) != 0 || saysReleased(out) || !strings.Contains(out, "legacy stop: no binding for this host; cut and unit stop, no revoke") || h.called("stop sw-blockvolume@vol-a.service") != 1 {
		t.Fatalf("stop=%d revokes=%v %s %s", code, h.lease.revoked(), out, errs)
	}
	if code, out, errs = runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second}); code != 0 || len(h.lease.revoked()) != 0 || !strings.Contains(out, "legacy stop") {
		t.Fatalf("rerun=%d %s %s", code, out, errs)
	}
}
