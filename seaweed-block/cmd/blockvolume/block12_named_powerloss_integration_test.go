//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// THE POWER-LOSS ROW OF THE NAMED RESTORE (the rule
// "a served copy never claims again" rested on
// the order of the syncs in the source, not on a power-loss test, and it
// matters for data once a second holder can follow a crashed one).
//
// With real binaries, a real filer (its data off the replayed device) and
// the named volume's durable root ON A dm-log-writes DEVICE, with no master:
//
//  1. X claims the volume on that root and serves THE FIRST GUEST I/O: A
//     READ. No guest write and NO GUEST FLUSH precede the mark: the local
//     store keeps its descriptor (the fresh flag and the mark) in the store
//     file, and a later sync of that file, such as a guest flush, would make
//     durable a flag the process itself had not synced, and hide exactly the
//     fault this row looks for;
//  2. THE POWER IS CUT right after: the process is frozen, the log is
//     marked, the process killed, and the log replayed ONLY UP TO THE MARK
//     onto a fresh device mounted at the same path: whatever the process had
//     not made durable is gone;
//  3. ON RETURN the local root, read from the replayed disk, is NOT FRESH and
//     is marked, and it carries the copy id the record names;
//  4. the record leaves X by a REAL restore (X is off): Y, on a fresh root on
//     another disk, serves a block X never had and detaches;
//  5. X's CLAIM of Y's version, from the replayed root, is REFUSED for good
//     (exit 78) with the record unchanged.
//
// WHAT THIS ROW MAY BE CREDITED WITH. Step 3 shows "the fresh flag was made
// durable BEFORE the first I/O was admitted" ONLY IF ITS RED CONTROL IS RED
// UNDER THE SAME HARNESS: the removal of the sync of the one descriptor
// publish that takes the fresh flag from true to false
// (core/storage/descriptor_v3.go: that slot is written and not synced; every
// other publish keeps its sync). The control must REACH THE FIRST READ (the
// process serves) and then fail at step 3 on the replayed fresh flag.
// The process may sync the store file for its own reasons between the
// admission and the mark (the attach's first cut), and then this row passes
// with or without that sync. Until that control has run red, the order
// "fresh cleared durably, then serve" rests on the source and on
// TestBlock12OpenAtNoServiceWhenTheFreshClearFails (a failed sync of the
// clear: no service), and this row is credited only with steps 4 and 5 after
// a power loss: the replayed copy never claims again.
//
// AS RUN (2026-12-21, with root, under the harness): the row passes as it is,
// AND IT PASSES WITH THAT CONTROL TOO: with the sync of that one publish
// removed the replayed root is still not fresh, because a later descriptor
// publish, before the mark, syncs the same slot file. THE CONTROL IS NOT RED,
// so this row is credited with steps 4 and 5 ONLY: after a power loss the
// replayed copy never claims again. It does not show that the clear of the
// fresh flag is durable before the first serve; that rests on the source
// and on TestBlock12OpenAtNoServiceWhenTheFreshClearFails. (A control that
// could go red needs the power cut held between the clear and the next
// publish; none is built.)
//
// Environment: SWBLOCK_REPLAY_ROOT and SWBLOCK_REPLAY_CUT as for
// TestPowerLossReplayChunkVolume; CHUNKSTORE_WEED; optional SWBLOCK_TEST_BINS
// and SWBLOCK_REPLAY_LOGS.
func TestPowerLossReplayNamedVolume_AServedCopyNeverClaimsAgain(t *testing.T) {
	root, cutTool := os.Getenv("SWBLOCK_REPLAY_ROOT"), os.Getenv("SWBLOCK_REPLAY_CUT")
	if root == "" && cutTool == "" {
		t.Skip("requires the isolated dm-log-writes replay harness")
	}
	if root == "" || cutTool == "" {
		t.Fatalf("SWBLOCK_REPLAY_ROOT=%q and SWBLOCK_REPLAY_CUT=%q must be set together", root, cutTool)
	}
	p := newNamedProc(t)
	if d := os.Getenv("SWBLOCK_REPLAY_LOGS"); d != "" {
		t.Cleanup(func() { copyLogs(t, p.h.dir, d) })
	}
	a := p.own()
	other := func() bvAddrs {
		return bvAddrs{data: handoffAddress(t), ctrl: handoffAddress(t), status: handoffAddress(t), nvme: handoffAddress(t)}
	}
	rootX := filepath.Join(root, "named-x") // on the replayed device
	if err := os.MkdirAll(rootX, 0o700); err != nil {
		t.Fatal(err)
	}
	// onDisk reads the local root's identity from its store file, with no
	// process running on it.
	onDisk := func(what string) (copyID string, fresh, marked bool) {
		t.Helper()
		ws, err := storage.OpenWALStore(filepath.Join(rootX, p.id.String(), "n1.bin"))
		if err != nil {
			t.Fatalf("%s: open X's local store from the disk: %v", what, err)
		}
		defer ws.Close()
		copyID, fresh, ok := ws.LayoutIdentity()
		if !ok {
			t.Fatalf("%s: X's local store carries no layout identity", what)
		}
		marked, _ = ws.ChunkStateMarker()
		return copyID, fresh, marked
	}

	// HELD MODE (SWBLOCK_REPLAY_MARK_AT=fresh-clear): the power cut is held
	// EXACTLY between the fresh clear and the next publish. X must be the
	// freshmark build (SWBLOCK_TEST_BINS): its hook writes the log's mark right
	// after the clear returns, and the test writes no mark of its own, so the
	// replay ends there. The tagged build differs from the product by that hook
	// alone (TestFreshMarkNeverInReleaseBuild).
	//   after-fresh-clear:   right after the fresh clear returns (the copy that
	//                        will serve): on return NOT fresh, marked, its claim
	//                        of Y's version REFUSED (78);
	//   before-fresh-retire: before the attach commit retires the fresh marker
	//                        (the claim landed, nothing attached): on return
	//                        FRESH and NOT marked, its claim of Y's version
	//                        ADMITTED as never attached, reading Y's block.
	heldAt := os.Getenv("SWBLOCK_REPLAY_MARK_AT")
	held := heldAt == "after-fresh-clear" || heldAt == "before-fresh-retire"
	heldBefore := heldAt == "before-fresh-retire"
	if heldAt != "" && !held {
		t.Fatalf("SWBLOCK_REPLAY_MARK_AT=%q: want after-fresh-clear or before-fresh-retire", heldAt)
	}
	if held {
		t.Setenv("SWBLOCK_FRESHMARK_CMD", cutTool)
		t.Setenv("SWBLOCK_FRESHMARK_AT", map[bool]string{false: "after", true: "before"}[heldBefore])
		t.Logf("HELD (%s): the replay ends at the freshmark hook's mark", heldAt)
	}

	// 1. X claims on the replayed device and serves the first guest I/O: a read.
	// Nothing the guest does here syncs the store file.
	volX := p.h.start(t, "powerloss-named-x", p.h.volume, p.args("s1", rootX, a)...)
	c := p.serve(t, volX, a.nvme) // held before the fresh marker's retire: the hook ran first, then X serves
	if held {
		// X has passed its hook point: no later process (Y, X's second start) marks.
		os.Unsetenv("SWBLOCK_FRESHMARK_CMD")
	}
	if got := c.read(t, 5, 4096); !bytes.Equal(got, make([]byte, 4096)) {
		t.Fatal("the first guest read of a new volume is not zeros")
	}

	// 2. The power is cut right after (held: at the hook's mark, already written).
	if err := volX.proc.Signal(syscall.SIGSTOP); err != nil {
		t.Fatalf("freeze X: %v", err)
	}
	if held {
		if !volX.has("freshmark: marked") {
			t.Fatalf("HELD mode, but X wrote no freshmark line: it is not the freshmark build; its log ends:\n%s", volX.tail(20))
		}
	} else {
		runReplayCut(t, cutTool, "mark")
	}
	volX.kill(t)
	c.close()
	runReplayCut(t, cutTool, "replay")
	claimed := p.record(t)
	if claimed.State != layout.StateLive || claimed.Holder != "s1/r1" {
		t.Fatalf("after the power loss the record is %s, held by %q; want live, s1/r1", layout.StateName(claimed.State), claimed.Holder)
	}

	copyID, fresh, marked := onDisk("after the power loss")
	switch {
	case !held:
		// 3. On return: not fresh on disk, marked, the record's copy.
		if fresh {
			t.Fatalf("after a power loss right after the first guest I/O the local root is FRESH again on disk (marked %t): its fresh flag was not cleared durably before the first serve", marked)
		}
		if !marked || copyID != claimed.ClaimID {
			t.Fatalf("after the power loss the local root is marked %t with copy id %q; want marked, the record's copy id %q", marked, copyID, claimed.ClaimID)
		}
	case heldBefore:
		// Held before the fresh marker's retire: fresh and NOT marked, never attached.
		if copyID != claimed.ClaimID {
			t.Fatalf("after the power loss the local root carries copy id %q; want the record's copy id %q", copyID, claimed.ClaimID)
		}
		if !fresh || marked {
			t.Fatalf("HELD before the fresh marker's retire: on return the local root is fresh %t, marked %t; want fresh and not marked (never attached)", fresh, marked)
		}
	default:
		// HELD right after the fresh clear. Sampled on the FIRST open of the
		// replayed copy, before anything writes to it: the copy's identity and
		// its mark must hold (a control whose copy is unmarked or another copy
		// proves nothing), then the raw write gate (on a disposable copy) and
		// the captured Fresh are reported, in that order, each on its own and
		// neither fatal.
		if copyID != claimed.ClaimID || !marked {
			t.Fatalf("HELD: on its first open the replayed copy carries copy id %q, marked %t; want the record's copy id %q and marked", copyID, marked, claimed.ClaimID)
		}
		// THE RAW WAL WRITE GATE, on a DISPOSABLE COPY of X's local store (the
		// replayed root stays untouched for the paused door below). THE SAME
		// DISK STATE SEEN THROUGH THE WRITE GATE; NO NAMED SERVICE REACHES THAT
		// GATE BEFORE THE UNCONDITIONAL CLEAR; NO CHANGED CLAIM ADMISSION IS
		// CREDITED.
		probe := filepath.Join(t.TempDir(), "probe")
		copyTree(t, filepath.Join(rootX, p.id.String()), probe)
		func() {
			ws, err := storage.OpenWALStore(filepath.Join(probe, "n1.bin"))
			if err != nil {
				t.Fatalf("the raw write gate: open the disposable copy: %v", err)
			}
			defer ws.Close()
			_, werr := ws.Write(300, bytes.Repeat([]byte{0x5a}, 4096))
			switch {
			case errors.Is(werr, storage.ErrLayoutFresh):
				t.Errorf("THE RAW WAL WRITE GATE REFUSED a write on a copy of the replayed root (marked %t): ErrLayoutFresh: the root is fresh again after the power loss", marked)
			case werr != nil:
				t.Fatalf("the raw write gate: an unexpected error: %v", werr)
			default:
				t.Logf("the raw WAL write gate on a copy of the replayed root (marked %t): a write passes (the root is not fresh)", marked)
			}
		}()
		// The Fresh captured on the first open (before the probe), reported after it.
		if fresh {
			t.Errorf("after a power loss right after the first guest I/O the local root is FRESH again on disk (marked %t): its fresh flag was not cleared durably before the first serve", marked)
		} else {
			t.Logf("HELD: captured on the first open: not fresh, marked, the record's copy")
		}
	}

	// 4. The record leaves X by a real restore; Y serves a block X never had and detaches.
	rootY, locksY := filepath.Join(p.h.dir, "powerloss-restore-root"), filepath.Join(p.h.dir, "powerloss-restore-locks")
	for _, d := range []string{rootY, locksY} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	y := other()
	version := fmt.Sprintf("%s,%d,%d", p.id, claimed.Gen, claimed.History())
	volY := p.h.start(t, "powerloss-named-y", p.h.volume, p.restoreArgs("s2", rootY, locksY, y, version, "s1/r1", "off")...)
	cy := p.serve(t, volY, y.nvme)
	yBlock := bytes.Repeat([]byte("written-by-the-restored"), 4096/23+1)[:4096]
	cy.write(t, 200, yBlock)
	cy.flush(t)
	cy.close()
	restored := p.record(t)
	if restored.Holder != "s2/r1" || restored.History() != claimed.History()+1 {
		t.Fatalf("after the restore the record is held by %q at history %d; want s2/r1 at %d", restored.Holder, restored.History(), claimed.History()+1)
	}
	tokenY := fmt.Sprintf("%s,%d", p.id, restored.Epoch)
	if out, errOut, code := p.env.h.run(t, "ops", "chunk", "detach", "--volume", "n1", "--status-addr", y.status, "--at", tokenY, "--timeout", "120s"); code != 0 {
		t.Fatalf("Y's detach: exit %d: %s %s", code, out, errOut)
	}
	if code := exited(t, volY, 30*time.Second, "Y after its detach"); code != 0 {
		t.Fatalf("Y after its detach exited %d; its log ends:\n%s", code, volY.tail(30))
	}
	sealed := p.record(t)
	if sealed.State != layout.StateDetached {
		t.Fatalf("after Y's detach the record is %s", layout.StateName(sealed.State))
	}

	// 5. X's claim of Y's version, from the replayed root.
	before := p.recordBytes(t)
	p.at = fmt.Sprintf("%s,%d", p.id, sealed.Gen)
	ax := other()
	again := p.h.start(t, "powerloss-named-x-claims", p.h.volume, p.args("s1", rootX, ax)...)
	if heldBefore {
		// Never attached: X is admitted at Y's version and reads the record's bytes.
		cx := p.serve(t, again, ax.nvme)
		if got := cx.read(t, 200, 4096); !bytes.Equal(got, yBlock) {
			t.Fatal("HELD before the fresh marker's retire: X, admitted at Y's version, does not read Y's block")
		}
		cx.close()
		again.kill(t)
		if idAfter, _, _ := onDisk("X admitted at Y's version"); idAfter != copyID {
			t.Fatalf("X, admitted at Y's version, carries copy id %q; want its own %q kept", idAfter, copyID)
		}
		p.noMaster(t)
		fmt.Printf("REPLAY_named_OK held=before-fresh-retire fresh_on_disk=%t marked_on_disk=%t claim_admitted=1 reads_y_block=1\n", fresh, marked)
		return
	}
	// A STATE CHECK, NOT DISCRIMINATING: the paused-volume door refuses for the
	// local mark, which the control's root carries too (only the on-disk Fresh
	// check and the raw write gate above tell the two apart).
	if code := exited(t, again, 90*time.Second, "X's claim of Y's version after the power loss"); code != 78 || !again.has("opening_refused") {
		t.Fatalf("X's claim of Y's version ended with %d; want exit 78 opening_refused; its log ends:\n%s", code, again.tail(20))
	}
	if !bytes.Equal(p.recordBytes(t), before) {
		t.Fatal("X's refused claim changed the record")
	}
	if _, stillFresh, _ := onDisk("after the refused claim"); stillFresh {
		t.Fatal("after the refused claim the local root is fresh on disk")
	}
	p.noMaster(t)
	fmt.Printf("REPLAY_named_OK power_cut_after_first_read_no_guest_flush=1 fresh_on_disk=%t marked_on_disk=%t claim_refused=78\n", fresh, marked)
}
