package master

import (
	"errors"
	"reflect"
	"runtime"
	"testing"
)

// A call's binding reconcile (register, ACK, move) is the whole pass
// restricted to the volumes it touches: its own volume, and any volume whose
// reconcile failed before. Another volume's call retires nothing of a volume
// it does not touch; the volume's own call retires exactly what the whole
// pass retires; and an interrupted reconcile is finished by the next call,
// whichever volume that call is for.
func TestWorkspaceBindingCallReconcilesItsVolumeAndRetries(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires the binding store's supported directory fsync")
	}
	want := []bindingRetirement{{"recover", "node-a", 1}, {"recover", "node-b", 2}}

	h := bindingReconcileHistory(t, false)
	rec := &interruptedBindingStore{workspaceBindingStore: h.lifecycle.WorkspaceBindings}
	h.workspaceMu.Lock()
	h.lifecycle.WorkspaceBindings = rec
	err := h.reconcileWorkspaceCall("other")
	h.workspaceMu.Unlock()
	if err != nil || len(rec.calls) != 0 {
		t.Fatalf("another volume's call retired %+v (%v): it must touch only its own volume", rec.calls, err)
	}
	h.workspaceMu.Lock()
	err = h.reconcileWorkspaceCall("recover")
	h.workspaceMu.Unlock()
	if err != nil || !reflect.DeepEqual(rec.calls, want) {
		t.Fatalf("the volume's own call retired %+v (%v), the whole pass retires %+v", rec.calls, err, want)
	}

	h2 := bindingReconcileHistory(t, false)
	fault := &interruptedBindingStore{workspaceBindingStore: h2.lifecycle.WorkspaceBindings, at: 2}
	h2.workspaceMu.Lock()
	h2.lifecycle.WorkspaceBindings = fault
	err = h2.reconcileWorkspaceCall("recover")
	h2.workspaceMu.Unlock()
	if !errors.Is(err, errBindingReconcileInterrupted) {
		t.Fatalf("interruption not propagated: %v", err)
	}
	h2.workspaceMu.Lock()
	err = h2.reconcileWorkspaceCall("other")
	h2.workspaceMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := fault.workspaceBindingStore.Get("recover")
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range got {
		if b.ServerID == "node-c" {
			if b.Retired {
				t.Fatalf("ACK retired restart reservation: %+v", b)
			}
			continue
		}
		epoch := map[string]uint64{"node-a": 1, "node-b": 2}[b.ServerID]
		if !b.Retired || b.RetiredEpoch != epoch {
			t.Fatalf("the next call did not finish the interrupted volume's retirements: %+v", got)
		}
	}
	if len(h2.bindingRetry) != 0 {
		t.Fatalf("volumes still marked for retry: %v", h2.bindingRetry)
	}
}
