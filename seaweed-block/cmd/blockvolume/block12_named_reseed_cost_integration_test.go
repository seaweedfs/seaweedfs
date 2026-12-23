//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// A MEASUREMENT, not a guard:
// WHAT A CLAIM ON A FRESH LOCAL ROOT COSTS. A named volume with
// SWBLOCK_RESEED_COST_MIB written (2048 for the page), cut and detached, is
// started again on the same host on an EMPTY local root (a detached volume's
// old copy never claims again). Printed, from the process's own status
// (Chunk.Stats.Hydration: lazy fetches of absent chunks; AbsentChunks):
//
//	the seconds from the process's start to its first served guest read;
//	the chunks fetched from the store BEFORE the first guest I/O, and by it:
//	  ALL AT ONCE (the claim waits for the whole image) or ON DEMAND;
//	the seconds and the chunks fetched until a full read of what was written;
//	and, beside it, PAUSE IN PLACE (stop by signal, start by name on the same
//	  root): seconds to the first guest read and chunks fetched.
//
// What must hold is asserted: every block read back is the block written.
// It runs only where SWBLOCK_RESEED_COST_MIB is set.
func TestBlock12Named_TheCostOfAClaimOnAFreshRoot(t *testing.T) {
	mib, _ := strconv.Atoi(os.Getenv("SWBLOCK_RESEED_COST_MIB"))
	if mib <= 0 || mib > 2048 {
		t.Skip("a measurement: set SWBLOCK_RESEED_COST_MIB to the MiB to write, 1 to 2048 (2048 for the page); the volume is 2 GiB")
	}
	p := newNamedProc(t)
	a := p.own()
	const chunkBytes = 4 << 20
	const step = 256 << 10 // one guest request
	size := int64(mib) << 20
	filer, base := p.env.cluster.filerGRPC, p.env.chunkPath
	// The invocation is literal for the CLI's argument guard: a 2 GiB volume.
	out, errOut, code := p.env.h.run(t, "ops", "chunk", "named-create", "--chunk-filer", filer, "--chunk-path", base, "--name", "big", "--size-bytes", "2147483648")
	var created map[string]any
	_ = json.Unmarshal([]byte(strings.TrimSpace(out)), &created)
	if code != 0 || created["outcome"] != "CREATED" {
		t.Fatalf("named-create big: exit %d: %s %s", code, out, errOut)
	}
	id := created["id"].(string)
	argsFor := func(at, root string) []string {
		return []string{"--volume-lock-dir-test-only", p.locks, "--named-volume", "big", "--at", at,
			"--server-id", "s1", "--replica-id", "r1",
			"--data-addr", a.data, "--ctrl-addr", a.ctrl, "--status-addr", a.status,
			"--durable-root", root, "--durable-impl", "walstore-chunk",
			"--chunk-filer", filer, "--chunk-path", base, "--chunk-control-endpoint",
			"--nvme-listen", a.nvme, "--nvme-subsysnqn", plannedHandoffNQN}
	}
	// request is the guest data of one 256 KiB request at lba: every 4 KiB
	// block carries its own block number, so a block read back elsewhere shows.
	request := func(lba uint64) []byte {
		b := make([]byte, step)
		for i := 0; i < step/4096; i++ {
			for j := 0; j < 4096; j += 8 {
				binary.LittleEndian.PutUint64(b[i*4096+j:], (lba+uint64(i))<<8|0xa5)
			}
		}
		return b
	}
	stats := func() kzStats { return kzReadStats(t, bvHost{status: a.status, volume: "big"}) }
	rootA, rootB := filepath.Join(p.h.dir, "big-root-a"), filepath.Join(p.h.dir, "big-root-b")
	for _, d := range []string{rootA, rootB} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	// THE VOLUME: written whole by its first holder, cut, detached.
	first := p.h.start(t, "big-first", p.h.volume, argsFor(id+",1", rootA)...)
	c := p.serve(t, first, a.nvme)
	wrote := time.Now()
	for off := int64(0); off < size; off += step {
		c.write(t, uint64(off/4096), request(uint64(off/4096)))
	}
	c.flush(t)
	c.close()
	writeSecs := time.Since(wrote).Seconds()
	token := startIncarnation(t, first)
	cut := time.Now()
	if out, errOut, code := p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "big", "--status-addr", a.status, "--at", token, "--timeout", "140s"); code != 0 {
		t.Fatalf("the cut of big: exit %d: %s %s", code, out, errOut)
	}
	cutSecs := time.Since(cut).Seconds()
	if out, errOut, code := p.env.h.run(t, "ops", "chunk", "detach", "--volume", "big", "--status-addr", a.status, "--at", token, "--timeout", "140s"); code != 0 {
		t.Fatalf("the detach of big: exit %d: %s %s", code, out, errOut)
	}
	if code := exited(t, first, 60*time.Second, "big's first holder after its detach"); code != 0 {
		t.Fatalf("big's first holder after its detach exited %d; its log ends:\n%s", code, first.tail(30))
	}
	_, sealed, err := p.cat.OpenNamed(t.Context(), "big")
	if err != nil || sealed.State != layout.StateDetached {
		t.Fatalf("after the detach the record of big: state %q %v", sealed.State, err)
	}
	chunks := int(size / chunkBytes)
	t.Logf("RESEED-COST the volume: %d MiB written in %.1f s (%d chunks of 4 MiB), cut in %.1f s, detached at generation %d", mib, writeSecs, chunks, cutSecs, sealed.Gen)

	// THE CLAIM ON A FRESH ROOT, the same host.
	at := fmt.Sprintf("%s,%d", id, sealed.Gen)
	t0 := time.Now()
	claim := p.h.start(t, "big-claim-fresh-root", p.h.volume, argsFor(at, rootB)...)
	c = p.serveTimed(t, claim, a.nvme)
	served := time.Since(t0).Seconds()
	before := stats()
	got := c.read(t, 0, 4096)
	firstIO := time.Since(t0).Seconds()
	afterFirst := stats()
	if !bytes.Equal(got, request(0)[:4096]) {
		t.Fatal("the claim's first guest read is not the block written")
	}
	t.Logf("RESEED-COST the claim on a fresh root: the process served NVMe %.2f s after its start; BEFORE any guest I/O: %d chunks fetched from the store, %d of the image's chunks still absent locally; its first 4 KiB guest read completed at %.2f s; after it: %d chunks fetched, %d absent",
		served, before.Hydration.Completed, before.AbsentChunks, firstIO, afterFirst.Hydration.Completed, afterFirst.AbsentChunks)
	mode := "ON DEMAND (chunks are fetched as they are read; the claim does not wait for the image)"
	if before.AbsentChunks == 0 && before.Hydration.Completed >= uint64(chunks) {
		mode = "ALL AT ONCE (the whole image was fetched before the first guest I/O)"
	}
	t.Logf("RESEED-COST the seed is %s", mode)
	full := time.Now()
	for off := int64(0); off < size; off += step {
		if got := c.read(t, uint64(off/4096), step); !bytes.Equal(got, request(uint64(off/4096))) {
			t.Fatalf("the claim's read at byte %d is not what was written", off)
		}
	}
	fullSecs := time.Since(full).Seconds()
	afterFull := stats()
	c.close()
	t.Logf("RESEED-COST a full read of the %d MiB after the claim: %.1f s (%.0f MiB/s); chunks fetched from the store in all: %d of %d (about %d MiB read from the store); fetch errors %d; absent after it: %d",
		mib, fullSecs, float64(mib)/fullSecs, afterFull.Hydration.Completed, chunks, afterFull.Hydration.Completed*chunkBytes>>20, afterFull.Hydration.FetchErrors, afterFull.AbsentChunks)

	// BESIDE IT: PAUSE IN PLACE (stop by signal, start by name, the same root).
	claim.term(t, 90*time.Second)
	t1 := time.Now()
	again := p.h.start(t, "big-pause-in-place", p.h.volume, argsFor(at, rootB)...)
	c = p.serveTimed(t, again, a.nvme)
	pbefore := stats()
	if got := c.read(t, 0, 4096); !bytes.Equal(got, request(0)[:4096]) {
		t.Fatal("after the pause in place the first guest read is not the block written")
	}
	pFirst := time.Since(t1).Seconds()
	full = time.Now()
	for off := int64(0); off < size; off += step {
		if got := c.read(t, uint64(off/4096), step); !bytes.Equal(got, request(uint64(off/4096))) {
			t.Fatalf("after the pause in place the read at byte %d is not what was written", off)
		}
	}
	pFull := time.Since(full).Seconds()
	pafter := stats()
	c.close()
	t.Logf("RESEED-COST pause in place (stop, then start by name on the same root): first guest read %.2f s after the start; chunks fetched from the store: %d before it, %d after a full read (%.1f s, %.0f MiB/s); absent: %d",
		pFirst, pbefore.Hydration.Completed, pafter.Hydration.Completed, pFull, float64(mib)/pFull, pafter.AbsentChunks)
	p.noMaster(t)
}
