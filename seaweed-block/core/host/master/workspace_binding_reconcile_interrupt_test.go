package master

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

type bindingRetirement struct {
	volume, server string
	epoch          uint64
}

var errBindingReconcileInterrupted = errors.New("injected retirement interruption")

type interruptedBindingStore struct {
	workspaceBindingStore
	at    int
	after bool
	calls []bindingRetirement
}

func (s *interruptedBindingStore) Retire(volume, server string, epoch uint64) error {
	s.calls = append(s.calls, bindingRetirement{volume, server, epoch})
	stop := len(s.calls) == s.at
	if stop && !s.after {
		return errBindingReconcileInterrupted
	}
	if err := s.workspaceBindingStore.Retire(volume, server, epoch); err != nil {
		return err
	}
	if stop {
		return errBindingReconcileInterrupted
	}
	return nil
}

// The history is made through the real product loop and guarded authority
// methods. Binding retirement is deliberately deferred, as if the process
// stopped between the durable authority event and binding reconciliation.
func bindingReconcileHistory(t *testing.T, legacySource bool) *Host {
	t.Helper()
	h, conn, ctx := reviewBindingHost(t)
	reviewLegacyBind(t, h, conn, ctx, "recover")
	if _, err := h.lifecycle.Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "node-c", DataAddr: "127.0.0.1:30000", CtrlAddr: "127.0.0.1:30001"}); err != nil {
		t.Fatal(err)
	}
	store := h.lifecycle.WorkspaceBindings
	bindings := []lifecycle.WorkspaceBinding{
		{VolumeID: "recover", ServerID: "node-a", DataAddr: "127.0.0.1:10000", CtrlAddr: "127.0.0.1:10001"},
		{VolumeID: "recover", ServerID: "node-b", DataAddr: "127.0.0.1:20000", CtrlAddr: "127.0.0.1:20001"},
		{VolumeID: "recover", ServerID: "node-c", DataAddr: "127.0.0.1:30000", CtrlAddr: "127.0.0.1:30001"},
	}
	for i, b := range bindings {
		if i == 0 && legacySource {
			continue
		}
		if err := store.Register(b); err != nil {
			t.Fatal(err)
		}
	}
	p := h.Publisher()
	ack := func(epoch uint64, server string) authority.WorkspaceHead {
		t.Helper()
		h.reads.note(server, "recover", "history-"+server, 1)
		if _, err := p.RenewWorkspaceLease(ctx, "recover", "r1", epoch, h.formatReadProof("recover", "r1", server, epoch)); err != nil {
			t.Fatal(err)
		}
		if err := p.BeginWorkspaceRevocation(ctx, "recover", "r1", epoch); err != nil {
			t.Fatal(err)
		}
		head := authority.WorkspaceHead{Gen: 9 + epoch, Epoch: epoch, Holder: server + "/r1", RemoteLSN: 42, Detached: true}
		if err := p.AckWorkspaceRevocation(ctx, "recover", authority.WorkspaceRevokeAck{ReplicaID: "r1", Epoch: epoch, HeadGen: head.Gen, Holder: head.Holder}, head); err != nil {
			t.Fatal(err)
		}
		return head
	}
	// Two cross-host moves, then a same-host successor. Only the first two
	// moves retire their sources; the final ACK retains node-c for restart.
	for i, target := range []lifecycle.WorkspaceBinding{bindings[1], bindings[2], bindings[2]} {
		epoch := uint64(i + 1)
		source := []string{"node-a", "node-b", "node-c"}[i]
		head := ack(epoch, source)
		h.reads.note(target.ServerID, "recover", "history-"+target.ServerID, 1)
		moved, err := p.MoveWorkspace(ctx, authority.WorkspaceMoveRequest{RequestID: fmt.Sprintf("move-%d", i), VolumeID: "recover", ExpectedReplicaID: "r1", ExpectedHost: source, ExpectedEpoch: epoch, TargetReplicaID: "r1", TargetHost: target.ServerID, TargetDataAddr: target.DataAddr, TargetCtrlAddr: target.CtrlAddr, Kind: "clean"}, head)
		if err != nil || !moved.Issued || moved.NewEpoch != epoch+1 {
			t.Fatalf("history move: %+v %v", moved, err)
		}
	}
	ack(4, "node-c")
	return h
}

func TestWorkspaceBindingReconcileInterruptedAtEveryRetireConverges(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires the binding store's supported directory fsync")
	}
	want := []bindingRetirement{{"recover", "node-a", 1}, {"recover", "node-b", 2}}
	for _, legacy := range []bool{false, true} {
		for _, after := range []bool{false, true} {
			for at := 1; at <= len(want); at++ {
				t.Run(fmt.Sprintf("legacy=%t/after=%t/retire=%d", legacy, after, at), func(t *testing.T) {
					h := bindingReconcileHistory(t, legacy)
					cfg := h.cfg
					history, _ := json.Marshal(h.Publisher().WorkspaceState("recover"))
					fault := &interruptedBindingStore{workspaceBindingStore: h.lifecycle.WorkspaceBindings, at: at, after: after}
					h.workspaceMu.Lock()
					h.lifecycle.WorkspaceBindings = fault
					err := h.reconcileWorkspaceBindings()
					h.workspaceMu.Unlock()
					if !errors.Is(err, errBindingReconcileInterrupted) {
						t.Fatalf("interruption not propagated: %v", err)
					}
					if !reflect.DeepEqual(fault.calls, want[:at]) {
						t.Fatalf("wrong retirement prefix: %+v", fault.calls)
					}
					// Read the actual durable prefix through a new store, not the wrapper's
					// memory. No later retirement may have run after the interrupted call.
					dir := filepath.Join(cfg.LifecycleStoreDir, "workspace-bindings")
					prefix, err := lifecycle.OpenWorkspaceBindingStore(dir)
					if err != nil {
						t.Fatal(err)
					}
					committed := at - 1
					if after {
						committed = at
					}
					list, _, err := prefix.Get("recover")
					if err != nil {
						t.Fatal(err)
					}
					for _, b := range list {
						index := map[string]int{"node-a": 0, "node-b": 1, "node-c": 2}[b.ServerID]
						if b.Retired != (index < committed) {
							t.Fatalf("wrong durable prefix: %+v", list)
						}
						if b.Retired && b.RetiredEpoch != want[index].epoch {
							t.Fatalf("wrong retirement epoch: %+v", b)
						}
					}
					closeTestMaster(t, h)
					// Host.New itself runs the production reconciliation before serving.
					restarted, err := New(cfg)
					if err != nil {
						t.Fatal("restart did not converge", err)
					}
					restarted.Start()
					t.Cleanup(func() { closeTestMaster(t, restarted) })
					got, _, err := restarted.lifecycle.WorkspaceBindings.Get("recover")
					if err != nil {
						t.Fatal(err)
					}
					// An absent legacy source is a hidden watermark, not an explicit binding.
					expected := 3
					if legacy {
						expected = 2
					}
					if len(got) != expected {
						t.Fatalf("wrong binding count after restart: %+v", got)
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
							t.Fatalf("restart did not finish retirements: %+v", got)
						}
					}
					unchanged, _ := json.Marshal(restarted.Publisher().WorkspaceState("recover"))
					if !bytes.Equal(history, unchanged) {
						t.Fatal("binding recovery changed durable authority history")
					}
					file := filepath.Join(dir, "bindings.json")
					before, err := os.ReadFile(file)
					if err != nil {
						t.Fatal(err)
					}
					restarted.workspaceMu.Lock()
					replayErr := restarted.reconcileWorkspaceBindings()
					restarted.workspaceMu.Unlock()
					if err := replayErr; err != nil {
						t.Fatal(err)
					}
					replay, err := os.ReadFile(file)
					if err != nil || !bytes.Equal(before, replay) {
						t.Fatal("replayed retirement changed durable binding state", err)
					}
					// Re-preparing the old source retains its retirement watermark. An old
					// issued move (or the same-host move) must not retire a new preparation.
					fresh := lifecycle.WorkspaceBinding{VolumeID: "recover", ServerID: "node-a", DataAddr: "127.0.0.1:40000", CtrlAddr: "127.0.0.1:40001"}
					if err := restarted.lifecycle.WorkspaceBindings.Register(fresh); err != nil {
						t.Fatal(err)
					}
					restarted.workspaceMu.Lock()
					replayErr = restarted.reconcileWorkspaceBindings()
					restarted.workspaceMu.Unlock()
					if err := replayErr; err != nil {
						t.Fatal(err)
					}
					durable, err := lifecycle.OpenWorkspaceBindingStore(dir)
					if err != nil {
						t.Fatal(err)
					}
					got, _, err = durable.Get("recover")
					if err != nil {
						t.Fatal(err)
					}
					found := false
					for _, b := range got {
						if b.ServerID == "node-a" {
							found = true
							if b.Retired || b.RetiredEpoch != 1 || b.DataAddr != fresh.DataAddr {
								t.Fatalf("old retirement killed re-prepared binding: %+v", b)
							}
						}
					}
					if !found {
						t.Fatal("re-prepared binding disappeared")
					}
				})
			}
		}
	}
}
