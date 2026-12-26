//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// startUnscheduled starts a holder with no scheduled snapshot and no
// maintenance pass, so that nothing but the guest writes and the opening
// write touches the record before the kill.
func startUnscheduled(t *testing.T, env *handoffEnv, name, id string) *daemon {
	t.Helper()
	return env.h.start(t, name, env.h.volume, append(env.volArgs(id), "--chunk-snapshot-schedule", "off", "--chunk-maintenance-interval", "0")...)
}

// requireNoCut fails unless the record shows no image committed since the
// claim: no Current, position 0, the claim's gen, at the given version.
func requireNoCut(t *testing.T, env *handoffEnv, claimed layoutHeadRecord, version int) layoutHeadRecord {
	t.Helper()
	out, _ := env.h.command(t, env.chunkShow()...)
	h, err := parseLayoutHead(out)
	if err != nil {
		t.Fatal(err)
	}
	cur := strings.TrimSpace(string(h.Current))
	if (cur != "" && cur != "null") || h.Position != 0 || h.Gen != claimed.Gen || h.Version != version {
		t.Fatalf("not the no-cut state at version %d: record version %d, gen %d (claim %d), position %d, current %s", version, h.Version, h.Gen, claimed.Gen, h.Position, cur)
	}
	return h
}

// cutsOK reads the holder's own status count of cuts that installed a HEAD
// (Chunk.Stats.CutsOK) from /status/durable, wherever it sits in the document.
func cutsOK(t *testing.T, env *handoffEnv, id string) float64 {
	t.Helper()
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get("http://" + env.hosts[id].status + "/status/durable?volume=v1")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	var doc any
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatalf("status: %v", err)
	}
	var found []float64
	var walk func(any)
	walk = func(v any) {
		switch x := v.(type) {
		case map[string]any:
			for k, c := range x {
				if n, ok := c.(float64); ok && k == "CutsOK" {
					found = append(found, n)
				}
				walk(c)
			}
		case []any:
			for _, c := range x {
				walk(c)
			}
		}
	}
	walk(doc)
	if len(found) != 1 {
		t.Fatalf("status names CutsOK %d times; want once", len(found))
	}
	return found[0]
}

// storeMarker reads the local store's chunk-state marker from its file, the
// way the store selects its descriptor: two 4096-byte slots at 0 and 4096,
// each "SWBK" and sealed by a CRC32C over its first 4092 bytes; the valid slot
// with the higher slot generation (bytes 72-80) is current; the marker is the
// little-endian uint16 at byte 306. The holder must be stopped.
func storeMarker(t *testing.T, root string) uint16 {
	t.Helper()
	var path string
	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && filepath.Base(p) == "v1.bin" {
			path = p
		}
		return nil
	})
	if path == "" {
		t.Fatalf("no v1.bin under %s", root)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	b := make([]byte, 8192)
	if _, err := io.ReadFull(f, b); err != nil {
		t.Fatal(err)
	}
	table := crc32.MakeTable(crc32.Castagnoli)
	var best []byte
	var bestGen uint64
	for _, off := range []int{0, 4096} {
		slot := b[off : off+4096]
		if string(slot[0:4]) != "SWBK" || binary.LittleEndian.Uint32(slot[4092:]) != crc32.Checksum(slot[:4092], table) {
			continue
		}
		if g := binary.LittleEndian.Uint64(slot[72:80]); best == nil || g > bestGen {
			best, bestGen = slot, g
		}
	}
	if best == nil {
		t.Fatalf("%s: no valid descriptor slot", path)
	}
	return binary.LittleEndian.Uint16(best[306:308])
}

// restartWriteAfterAdopt requires the restarted process's FIRST write of this
// volume's record (its log names the record by volume_id) to come after its
// log shows the assignment adopted, and to be built on the generation read
// before the kill: so no write of the record came between.
func restartWriteAfterAdopt(t *testing.T, d *daemon, volumeID []byte, beforeGen uint64) {
	t.Helper()
	id := hex.EncodeToString(volumeID)
	if len(id) != 32 {
		t.Fatalf("the record's volume id %q is not 16 bytes", id)
	}
	data, _ := os.ReadFile(d.log)
	adopt, write := -1, -1
	var line string
	for i, l := range strings.Split(string(data), "\n") {
		if adopt < 0 && strings.Contains(l, "blockvolume: volume v1 adopted as PRIMARY") {
			adopt = i
		}
		if write < 0 && strings.Contains(l, "layout: HEAD write") && strings.Contains(l, "volume_id="+id) {
			write, line = i, l
		}
	}
	if adopt < 0 || write < 0 {
		t.Fatalf("the restarted process's log: adoption at line %d, its first write of record %s at line %d; want both", adopt, id, write)
	}
	if write < adopt {
		t.Fatalf("the restarted process wrote record %s (line %d) before its assignment was adopted (line %d): %s", id, write, adopt, line)
	}
	want := fmt.Sprintf(" gen=%d->%d ", beforeGen, beforeGen+1)
	if !strings.Contains(line, want) {
		t.Fatalf("the restarted process's first write of the record is not built on the generation read before the kill (%d): %s", beforeGen, line)
	}
	t.Logf("FACT: the restarted process's first record write (line %d) follows its adoption (line %d), gen %d->%d", write, adopt, beforeGen, beforeGen+1)
}

// A cluster at level 1 from the start: a volume is claimed and written, NO
// cut completes (no schedule, no maintenance), and the same holder is
// restarted with the master up. The record is version 0 with no image (the
// cap row's state); it must serve again.
func TestBlock12RestartBeforeAnyCutServesAtLevelOne(t *testing.T) {
	env := startHandoffEnv(t, 1)
	first := startUnscheduled(t, env, "blockvolume-s1", "s1")
	env.adopt(t, first, "s1")
	out, _ := env.h.command(t, env.chunkShow()...)
	claimed, err := parseLayoutHead(out)
	if err != nil {
		t.Fatal(err)
	}
	acked := pattern("b12-nocut-000001")
	env.writeBlock(t, "s1", 0, acked)
	// Measured on 4.58: a claim on a level-1 cluster writes a version-0 record;
	// only a commit raises it. So this is the cap row's state: version 0, no
	// image, on a level-1 cluster.
	before := requireNoCut(t, env, claimed, 0)
	if n := cutsOK(t, env, "s1"); n != 0 {
		t.Fatalf("the holder's status counts %v completed cuts before the kill; want 0", n)
	}
	t.Logf("FACT before the kill: record version %d, gen %d, position %d, no Current, status CutsOK 0 (level-1 cluster)", before.Version, before.Gen, before.Position)
	first.kill(t)
	if m := storeMarker(t, env.hosts["s1"].root); m != 1 {
		t.Fatalf("the local store's chunk-state marker is %d before the restart; want 1 (the cap row's marked store)", m)
	}
	t.Log("FACT: the local store's chunk-state marker is 1 (read from the descriptor, byte 306)")
	began := time.Now()
	again := startUnscheduled(t, env, "blockvolume-s1-again", "s1")
	poll(t, 90*time.Second, "the restarted holder never served with the master up (no cut had completed)", func() bool { return env.frontendReadyAt("s1") })
	t.Logf("restarted holder ready %s after its start, master up", time.Since(began).Round(time.Millisecond))
	restartWriteAfterAdopt(t, again, before.VolumeID, before.Gen)
	if !bytes.Equal(env.readBlock(t, "s1", 0), acked) {
		t.Fatal("an acknowledged write is missing after the restart")
	}
}

// The upgrade path: a cluster upgraded from v1.0 and not yet finalized (level
// 0); a volume is claimed and written at level 0; the cluster is finalized to
// level 1; NO cut completes. The store is unmarked (an upgraded volume before
// its first restart). The same holder restarted with the master up waits for
// the master, writes its record only after the adoption and
// attaches at the assigned level: the store is marked; restarted again (case
// (i)'s state) it serves again, the same way.
func TestBlock12UpgradedVolumeRestartsTwiceBeforeAnyCut(t *testing.T) {
	handoffMasterStorePrep = func(t *testing.T, dir string) {
		// An upgraded, not finalized store: the v1.0.x attestation form.
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "store-attestations.json"), []byte("{}"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	defer func() { handoffMasterStorePrep = nil }()
	env := startHandoffEnv(t, 1)
	level, _ := env.h.command(t, "cluster", "format-level", "--master", env.h.masterAddr)
	if !strings.Contains(level, "0") {
		t.Fatalf("setup: the cluster's format level reads %q; want 0 (upgraded, not finalized)", level)
	}
	first := startUnscheduled(t, env, "blockvolume-s1", "s1")
	env.adopt(t, first, "s1")
	out, _ := env.h.command(t, env.chunkShow()...)
	claimed, err := parseLayoutHead(out)
	if err != nil {
		t.Fatal(err)
	}
	acked := pattern("b12-finl-nocut-1")
	env.writeBlock(t, "s1", 0, acked)
	fin, ferr, code := env.h.run(t, "cluster", "finalize-format", "--master", env.h.masterAddr)
	t.Logf("finalize-format: exit %d %s %s", code, strings.TrimSpace(fin), strings.TrimSpace(ferr))
	level, _ = env.h.command(t, "cluster", "format-level", "--master", env.h.masterAddr)
	if !strings.Contains(level, "1") {
		t.Fatalf("the finalize did not raise the cluster to level 1: format-level reads %q", level)
	}
	before := requireNoCut(t, env, claimed, 0)
	if n := cutsOK(t, env, "s1"); n != 0 {
		t.Fatalf("the holder's status counts %v completed cuts before the kill; want 0", n)
	}
	first.kill(t)
	if m := storeMarker(t, env.hosts["s1"].root); m != 0 {
		t.Fatalf("before the first restart the local store's marker is %d; want 0 (an upgraded volume before its first restart)", m)
	}
	t.Logf("FACT before the first restart: record version %d, gen %d, position %d, no Current, status CutsOK 0; the local store's marker is 0", before.Version, before.Gen, before.Position)
	began := time.Now()
	again := startUnscheduled(t, env, "blockvolume-s1-again", "s1")
	poll(t, 90*time.Second, "the restarted holder never served after the finalize (no cut had completed)", func() bool { return env.frontendReadyAt("s1") })
	t.Logf("restarted holder ready %s after its start, master up", time.Since(began).Round(time.Millisecond))
	restartWriteAfterAdopt(t, again, before.VolumeID, before.Gen) // an old birth starts only with the master
	if !bytes.Equal(env.readBlock(t, "s1", 0), acked) {
		t.Fatal("an acknowledged write is missing after the restart")
	}
	// The restart waited for the master and attached at the
	// assigned level 1, so the store is MARKED now; the record is still version
	// 0 with no image (case (i)'s state, reached by upgrade).
	if n := cutsOK(t, env, "s1"); n != 0 {
		t.Fatalf("the first restart's status counts %v completed cuts; want 0", n)
	}
	mid := requireNoCut(t, env, layoutHeadRecord{Gen: before.Gen + 1}, 0)
	again.kill(t)
	if m := storeMarker(t, env.hosts["s1"].root); m != 1 {
		t.Fatalf("after the first restart's adoption the local store's marker is %d; want 1 (attached at the assigned level)", m)
	}
	t.Logf("FACT after the first restart: record version %d, gen %d, no Current, CutsOK 0; the local store's marker is 1 (attached at the master's level)", mid.Version, mid.Gen)
	third := startUnscheduled(t, env, "blockvolume-s1-third", "s1")
	poll(t, 90*time.Second, "the second restart never served", func() bool { return env.frontendReadyAt("s1") })
	restartWriteAfterAdopt(t, third, mid.VolumeID, mid.Gen)
	if !bytes.Equal(env.readBlock(t, "s1", 0), acked) {
		t.Fatal("an acknowledged write is missing after the second restart")
	}
}
