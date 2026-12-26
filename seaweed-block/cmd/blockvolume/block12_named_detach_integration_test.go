//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// THE DETACH THROUGH THE ENTRY and THE REPLAY, by
// the real binaries against a real filer, no master.
//
//  1. A named process serves; a detach with its start line's token seals the
//     record (Detached at that epoch); the answer carries "sealed" <id>,<g>
//     of that record, and the process exits 0 (named_detached) within the
//     close bound.
//  2. The same detach repeated with no process READS the record, writes
//     nothing, and answers the same seal.
//  3. A new claim at the sealed version by a NEW COPY (a fresh durable root;
//     a new incarnation, epoch + 1), then
//     a stop and a RESTART BY THE OLD COMMAND LINE (the first --at): the
//     restart keeps the new epoch, so the start line prints the new token.
//     THE OLD TOKEN replayed (a detach, a cut, the offline repeat) has ZERO
//     effects: refused, the record's bytes unchanged, the process still up.
//     The current token works (a cut).
//  4. The current incarnation detaches (exit 0); the OLD token's offline
//     repeat then still refuses: a later incarnation's seal is never
//     reported as its own.
func TestBlock12NamedDetach_TheReplayOfAnOldTokenHasNoEffect(t *testing.T) {
	h := newPlannedHandoffHarness(t)
	env := &handoffEnv{h: h, cluster: startWorkspaceWeed(t), chunkPath: fmt.Sprintf("/named-detach-%d", time.Now().UnixNano())}
	ctx := context.Background()

	// The invocations are written out literally: the CLI's argument guard
	// (cmd/sw-block, TestIntegrationTestInvocationsParse) reads them here.
	out, errOut, code := env.h.run(t, "ops", "chunk", "named-create", "--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--name", "n2", "--size-bytes", "268435456")
	var created map[string]any
	_ = json.Unmarshal([]byte(out), &created)
	if code != 0 || created["outcome"] != "CREATED" {
		t.Fatalf("named-create: exit %d: %s %s", code, out, errOut)
	}
	id, err := layout.ParseVolumeID(created["id"].(string))
	if err != nil {
		t.Fatal(err)
	}
	firstAt := id.String() + ",1"
	// Copy A serves the first incarnation; copy B (a FRESH durable root: a
	// served root has cleared Fresh, and a claim from it is refused) makes
	// the new claim, and the restart by the old command line runs on B.
	base := filepath.Join(h.dir, "named-root-a")
	baseB := filepath.Join(h.dir, "named-root-b")
	lockDir := filepath.Join(h.dir, "named-locks")
	for _, d := range []string{base, baseB, lockDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	args := func(at, base string) []string {
		return []string{"--volume-lock-dir-test-only", lockDir, "--named-volume", "n2", "--at", at,
			"--server-id", "s1", "--replica-id", "r1",
			"--data-addr", h.dataAddr, "--ctrl-addr", h.ctrlAddr, "--status-addr", h.statusAddr,
			"--durable-root", base, "--durable-impl", "walstore-chunk",
			"--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--chunk-control-endpoint",
			"--chunk-maintenance-interval", "2s",
			"--nvme-listen", h.nvmeAddr, "--nvme-subsysnqn", plannedHandoffNQN}
	}
	client := env.cluster.client(t, env.chunkPath)
	cat, err := chunkstore.NewBCatalog(client, client, env.chunkPath)
	if err != nil {
		t.Fatal(err)
	}
	record := func() layout.Head {
		t.Helper()
		_, rec, err := cat.OpenNamed(ctx, "n2")
		if err != nil {
			t.Fatalf("the record of n2: %v", err)
		}
		return rec
	}
	recEntry, err := layout.NamedRecordEntry("n2")
	if err != nil {
		t.Fatal(err)
	}
	recordBytes := func() []byte {
		t.Helper()
		e, err := client.LookupEntry(ctx, path.Join(env.chunkPath, layout.NamedRecordDir), recEntry)
		if err != nil {
			t.Fatal(err)
		}
		return append(append([]byte(nil), e.Content...), e.Extended["swb.layout.gen"]...)
	}
	serve := func(d *daemon) {
		t.Helper()
		poll(t, 90*time.Second, "the named volume never served NVMe; its log ends:\n"+d.tail(40), func() bool {
			select {
			case <-d.done:
				t.Fatalf("the named volume's process ended before it served; its log ends:\n%s", d.tail(40))
			default:
			}
			c, derr := dialNVMeErr(h.nvmeAddr, plannedHandoffNQN)
			if derr == nil {
				c.close()
			}
			return derr == nil
		})
	}
	sealedOf := func(out string) string {
		var a struct {
			Sealed string `json:"sealed"`
		}
		_ = json.Unmarshal([]byte(strings.TrimSpace(out)), &a)
		return a.Sealed
	}
	exitsZero := func(d *daemon, what string) {
		t.Helper()
		// The close bound is 10 s; 30 s is the unit's stop budget.
		wctx, cancel := waits.Deadline(t, ctx, 30*time.Second)
		defer cancel()
		if err := waits.Closed(wctx, what+": the process did not exit after its own detach", d.done); err != nil {
			t.Fatalf("%v; its log ends:\n%s", err, d.tail(30))
		}
		if d.err != nil || !d.has("named_detached") {
			t.Fatalf("%s: the process ended with %v (want exit 0, named_detached); its log ends:\n%s", what, d.err, d.tail(30))
		}
	}

	// 1. Serve, then detach with the start line's token.
	vol := h.start(t, "named-n2", h.volume, args(firstAt, base)...)
	serve(vol)
	oldToken := startIncarnation(t, vol)
	out, errOut, code = env.h.run(t, "ops", "chunk", "detach", "--volume", "n2", "--status-addr", h.statusAddr, "--at", oldToken, "--timeout", "120s")
	sealed := record()
	wantSeal := fmt.Sprintf("%s,%d", id, sealed.Gen)
	if code != 0 || sealedOf(out) != wantSeal || sealed.State != layout.StateDetached || fmt.Sprintf("%s,%d", id, sealed.Epoch) != oldToken {
		t.Fatalf("the detach: exit %d: %s %s; the record %s at epoch %d generation %d; want exit 0, sealed %s, the record Detached at the token's epoch", code, out, errOut, sealed.State, sealed.Epoch, sealed.Gen, wantSeal)
	}
	exitsZero(vol, "the first incarnation")
	t.Logf("NAMED-DETACH: sealed %s by the token %s; the process exited 0", wantSeal, oldToken)

	// 2. The repeat with no process: a read, nothing written, the same seal.
	untouched := recordBytes()
	out, errOut, code = env.h.run(t, "ops", "chunk", "detach", "--volume", "n2", "--status-addr", h.statusAddr, "--at", oldToken, "--named-volume", "n2", "--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--timeout", "30s")
	if code != 0 || sealedOf(out) != wantSeal || !bytes.Equal(recordBytes(), untouched) {
		t.Fatalf("the repeat with no process: exit %d: %s %s; want exit 0, the same seal %s, the record unchanged", code, out, errOut, wantSeal)
	}

	// 3. A new claim at the sealed version, a stop, a restart by the OLD
	// command line.
	vol2 := h.start(t, "named-n2-claim", h.volume, args(wantSeal, baseB)...)
	serve(vol2)
	newToken := startIncarnation(t, vol2)
	if newToken == oldToken {
		t.Fatalf("the new claim prints the old incarnation %s", oldToken)
	}
	vol2.term(t, 60*time.Second)
	vol3 := h.start(t, "named-n2-old-argv", h.volume, args(firstAt, baseB)...)
	serve(vol3)
	if again := startIncarnation(t, vol3); again != newToken {
		t.Fatalf("the restart by the old command line prints %s; want the current incarnation %s (a restart keeps the epoch)", again, newToken)
	}
	untouched = recordBytes()
	for what, argv := range map[string][]string{
		"the old detach":         {"ops", "chunk", "detach", "--volume", "n2", "--status-addr", h.statusAddr, "--at", oldToken, "--timeout", "120s"},
		"the old cut":            {"ops", "chunk", "cut", "--volume", "n2", "--status-addr", h.statusAddr, "--at", oldToken, "--timeout", "120s"},
		"the old offline repeat": {"ops", "chunk", "detach", "--volume", "n2", "--status-addr", h.statusAddr, "--at", oldToken, "--named-volume", "n2", "--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--timeout", "30s"},
	} {
		out, errOut, code = env.h.run(t, argv...)
		if code == 0 || !strings.Contains(out+errOut, "named_incarnation_mismatch") || sealedOf(out) != "" {
			t.Fatalf("%s replayed after the new claim: exit %d: %s %s; want refused, named_incarnation_mismatch, no seal", what, code, out, errOut)
		}
		if !bytes.Equal(recordBytes(), untouched) {
			t.Fatalf("%s replayed changed the record", what)
		}
		select {
		case <-vol3.done:
			t.Fatalf("%s replayed ended the current process; its log ends:\n%s", what, vol3.tail(30))
		default:
		}
	}
	out, errOut, code = env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n2", "--status-addr", h.statusAddr, "--at", newToken, "--timeout", "120s")
	if code != 0 {
		t.Fatalf("the cut with the current token: exit %d: %s %s", code, out, errOut)
	}
	t.Logf("NAMED-REPLAY: after a detach, a new claim and a restart by the old command line, the old token %s had zero effects; the current token %s was taken", oldToken, newToken)

	// 4. The current incarnation detaches; the old token's repeat still
	// refuses.
	out, errOut, code = env.h.run(t, "ops", "chunk", "detach", "--volume", "n2", "--status-addr", h.statusAddr, "--at", newToken, "--timeout", "120s")
	later := record()
	if code != 0 || sealedOf(out) != fmt.Sprintf("%s,%d", id, later.Gen) || later.State != layout.StateDetached {
		t.Fatalf("the current incarnation's detach: exit %d: %s %s; record %s generation %d", code, out, errOut, later.State, later.Gen)
	}
	exitsZero(vol3, "the current incarnation")
	untouched = recordBytes()
	out, errOut, code = env.h.run(t, "ops", "chunk", "detach", "--volume", "n2", "--status-addr", h.statusAddr, "--at", oldToken, "--named-volume", "n2", "--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--timeout", "30s")
	if code == 0 || sealedOf(out) != "" || !strings.Contains(out+errOut, fmt.Sprintf("epoch %d", later.Epoch)) || !bytes.Equal(recordBytes(), untouched) {
		t.Fatalf("the old token's repeat after the later detach: exit %d: %s %s; want a refusal showing epoch %d, no seal, nothing written", code, out, errOut, later.Epoch)
	}
}
