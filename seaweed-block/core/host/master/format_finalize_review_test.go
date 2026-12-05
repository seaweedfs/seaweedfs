package master

import (
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

func formatReviewLineRig(t *testing.T) *isolationRig {
	t.Helper()
	dir := upgradedStoreDir(t)
	disk, err := authority.NewFileAuthorityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	err = disk.Put(authority.DurableRecord{VolumeID: "v", ReplicaID: "r1", Epoch: 1,
		EndpointVersion: 1, WriteSeq: 1, DataAddr: hbPorts["node-b"][0],
		CtrlAddr: hbPorts["node-b"][1], Incarnation: "old-v"})
	if err != nil {
		t.Fatal(err)
	}
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}
	r := newIsolationRig(t, false, dir, t.TempDir())
	r.createVolume(t, "v")
	r.place(t, "v", "node-b")
	r.createVolume(t, "sibling")
	r.place(t, "sibling", "node-b")
	r.m.Publisher().FinalizeFormatLevel()
	r.m.format.v.Store(1)
	return r
}

func TestFormatRefreshUsesItsOwnReportDespiteAnOldSibling(t *testing.T) {
	if !finalizeServingChild(t) {
		return
	}
	r := formatReviewLineRig(t)
	if err := r.fgProcessHeartbeat("node-b", "old-sibling", "sibling", 0); err != nil {
		t.Fatal(err)
	}
	if err := r.fgProcessHeartbeat("node-b", "new-v", "v", 1); err != nil {
		t.Fatal(err)
	}
	line, ok := r.m.Publisher().VolumeAuthorityLine("v")
	if !ok {
		t.Fatal("missing existing line")
	}
	ask := authority.AssignmentAsk{VolumeID: "v", ReplicaID: line.ReplicaID,
		DataAddr: line.DataAddr, CtrlAddr: line.CtrlAddr, Intent: authority.IntentRefreshEndpoint,
		Incarnation: "new-v", ExpectCurrent: &authority.ExpectedLine{ReplicaID: line.ReplicaID,
			Epoch: line.Epoch, DataAddr: line.DataAddr, CtrlAddr: line.CtrlAddr}}
	called := false
	if err := r.m.admitWorkspacePublicationNow(ask, func() error { called = true; return nil }); err != nil || !called {
		t.Fatalf("capable existing-holder refresh blocked by sibling: called=%v err=%v", called, err)
	}
	// A new placement still faces the server-wide known-old gate.
	ask.Intent, ask.ExpectCurrent = authority.IntentBind, nil
	if err := r.m.admitWorkspacePublicationNow(ask, func() error { t.Error("new placement admitted"); return nil }); err == nil {
		t.Fatal("new placement ignored the old sibling")
	}
	ask.Intent = authority.IntentRefreshEndpoint
	ask.ExpectCurrent = &authority.ExpectedLine{ReplicaID: line.ReplicaID, Epoch: line.Epoch,
		DataAddr: line.DataAddr, CtrlAddr: line.CtrlAddr}
	if err := r.fgProcessHeartbeat("node-b", "old-v-replacement", "v", 0); err != nil {
		t.Fatal(err)
	}
	if err := r.m.admitWorkspacePublicationNow(ask, func() error { t.Error("old refresh admitted"); return nil }); err == nil {
		t.Fatal("refresh ignored its own old report")
	}
}

func TestFormatPlacedLineKeepsItsReportWait(t *testing.T) {
	if !finalizeServingChild(t) {
		return
	}
	r := formatReviewLineRig(t)
	if err := r.fgProcessHeartbeat("node-b", "reported-sibling", "sibling", 1); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	waits := r.m.grantWaits(start)["node-b"]
	if len(waits) != 1 || waits[0].volume != "v" {
		t.Fatalf("placed unreported holder disappeared from waits: %+v", waits)
	}
	late := r.m.grantWaits(start.Add(r.m.grantStartupWindow() + time.Second))["node-b"]
	if len(late) != 1 || late[0].volume != "v" || !late[0].late {
		t.Fatalf("placed holder has no overdue warning: %+v", late)
	}
	if err := r.fgProcessHeartbeat("node-b", "reported-v", "v", 1); err != nil {
		t.Fatal(err)
	}
	if waits := r.m.grantWaits(start)["node-b"]; len(waits) != 0 {
		t.Fatalf("reported holder still waits: %+v", waits)
	}
}

//go:noinline
func queuedReviewFinalize(h *Host, result chan<- error) {
	_, _, err := h.FinalizeFormat(1)
	result <- err
}

func TestQueuedFinalizeDoesNotHoldWorkspaceAdmission(t *testing.T) {
	if !finalizeServingChild(t) {
		return
	}
	r := newIsolationRig(t, false, upgradedStoreDir(t), t.TempDir())
	r.m.finalizeMu.Lock() // the serializer the active durable finalize holds
	release := sync.OnceFunc(r.m.finalizeMu.Unlock)
	t.Cleanup(release)
	done := make(chan error, 1)
	go queuedReviewFinalize(r.m, done)
	for {
		stacks := make([]byte, 1<<20)
		n := runtime.Stack(stacks, true)
		waiting := false
		for _, stack := range strings.Split(string(stacks[:n]), "\n\n") {
			if strings.Contains(stack, "queuedReviewFinalize") && strings.Contains(stack, "sync.(*Mutex).lockSlow") {
				waiting = true
			}
		}
		if waiting {
			break
		}
		select {
		case <-r.ctx.Done():
			t.Fatal("second finalize never waited on serialization")
		default:
			runtime.Gosched()
		}
	}
	admitted := make(chan struct{})
	go func() { r.m.workspaceMu.Lock(); r.m.workspaceMu.Unlock(); close(admitted) }()
	select {
	case <-admitted:
	case <-r.ctx.Done():
		t.Fatal("queued finalize holds workspace admission behind the durable write")
	}
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-r.ctx.Done():
		t.Fatal("queued finalize did not finish")
	}
}
