//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
)

// Against a REAL filer, by the real binaries, with NO MASTER PROCESS AT
// ALL: none is started in this test, and a named volume's process is given no
// master address (the flag is refused beside --named-volume).
//
// A named volume is created by the real command, then its process is started
// at the created (id, generation). It opens by its own write, serves a write
// and a read over NVMe, and the record says Live, held by this process. Its
// schedule snapshots on its own; its entry takes a request that changes the
// volume only when the request names this incarnation. A
// listener standing where this harness would put a master counts ZERO
// connections. The process is stopped and started again with the SAME --at:
// it opens by rule 4 (its own copy's restart) and the block reads back.
//
// Then the name of a record with NO birth (a volume born before 1.2, its
// record planted at names/<name>): the process ends for good (exit 78) at
// its read by name, BEFORE ANY SEED OR WRITE: zero record writes, zero
// objects under the id, the old-birth volume as it was, no local directory.
func TestBlock12NamedStart_ServesWithNoMaster(t *testing.T) {
	h := newPlannedHandoffHarness(t)
	env := &handoffEnv{h: h, cluster: startWorkspaceWeed(t), chunkPath: fmt.Sprintf("/named-%d", time.Now().UnixNano())}

	// Where this harness puts a master: here it is only a counter.
	ln, err := net.Listen("tcp", h.masterAddr)
	if err != nil {
		t.Fatalf("the listener where a master would stand: %v", err)
	}
	var masterConns atomic.Int64
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			masterConns.Add(1)
			_ = c.Close()
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })

	// The invocation is written out literally: the CLI's argument guard
	// (cmd/sw-block, TestIntegrationTestInvocationsParse) reads it here.
	out, errOut, code := env.h.run(t, "ops", "chunk", "named-create", "--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--name", "n1", "--size-bytes", "268435456")
	var created map[string]any
	_ = json.Unmarshal([]byte(out), &created)
	if code != 0 || created["outcome"] != "CREATED" {
		t.Fatalf("named-create: exit %d: %s %s", code, out, errOut)
	}
	id, err := layout.ParseVolumeID(created["id"].(string))
	if err != nil {
		t.Fatal(err)
	}
	at := id.String() + ",1" // a created record is at generation 1

	base := filepath.Join(h.dir, "named-root")
	lockDir := filepath.Join(h.dir, "named-locks")
	for _, d := range []string{base, lockDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	args := func(name, at string) []string {
		return []string{"--volume-lock-dir-test-only", lockDir, "--named-volume", name, "--at", at,
			"--server-id", "s1", "--replica-id", "r1",
			"--data-addr", h.dataAddr, "--ctrl-addr", h.ctrlAddr, "--status-addr", h.statusAddr,
			"--durable-root", base, "--durable-impl", "walstore-chunk",
			"--chunk-filer", env.cluster.filerGRPC, "--chunk-path", env.chunkPath, "--chunk-control-endpoint",
			"--chunk-snapshot-schedule", "daily:3", "--chunk-maintenance-interval", "2s",
			"--nvme-listen", h.nvmeAddr, "--nvme-subsysnqn", plannedHandoffNQN}
	}

	ctx := context.Background()
	client := env.cluster.client(t, env.chunkPath)
	cat, err := chunkstore.NewBCatalog(client, client, env.chunkPath)
	if err != nil {
		t.Fatal(err)
	}
	record := func() layout.Head {
		t.Helper()
		_, rec, err := cat.OpenNamed(ctx, "n1")
		if err != nil {
			t.Fatalf("the record of n1: %v", err)
		}
		return rec
	}
	dial := func(d *daemon) *nvmeInitiator {
		t.Helper()
		var c *nvmeInitiator
		poll(t, 90*time.Second, "the named volume never served NVMe; its log ends:\n"+d.tail(40), func() bool {
			select {
			case <-d.done:
				t.Fatalf("the named volume's process ended before it served; its log ends:\n%s", d.tail(40))
			default:
			}
			var derr error
			c, derr = dialNVMeErr(h.nvmeAddr, plannedHandoffNQN)
			return derr == nil
		})
		return c
	}

	// 1. The first start: by the claim of exactly (id, 1).
	vol := h.start(t, "named-n1", h.volume, args("n1", at)...)
	c := dial(vol)
	block := bytes.Repeat([]byte("named-no-master!"), 4096/16)
	c.write(t, 7, block)
	c.flush(t)
	if got := c.read(t, 7, len(block)); !bytes.Equal(got, block) {
		t.Fatal("the block written through the named volume does not read back")
	}
	c.close()
	rec := record()
	if rec.State != layout.StateLive || rec.Holder != "s1/r1" || rec.Gen <= 1 || rec.VolumeID != id {
		t.Fatalf("the record while the process serves: state %s holder %q generation %d; want Live, held by s1/r1, past generation 1", rec.State, rec.Holder, rec.Gen)
	}
	if ep := rec.Endpoint(); ep.Data != h.dataAddr || ep.Control != h.ctrlAddr {
		t.Fatalf("the record's endpoint %+v; want the addresses this process serves (%s, %s)", ep, h.dataAddr, h.ctrlAddr)
	}
	if _, err := os.Stat(filepath.Join(base, id.String())); err != nil {
		t.Fatalf("the local directory <durable-root>/<the record's full id>: %v", err)
	}
	if n := masterConns.Load(); n != 0 {
		t.Fatalf("the listener where a master would stand counted %d connections; want 0", n)
	}
	t.Logf("NAMED-START: served at generation %d with no master; connections to the master's address: %d", rec.Gen, masterConns.Load())

	// 1a. THE SCHEDULE. A named process started with a schedule takes its
	// FIRST scheduled snapshot on its own at the attach, with no master,
	// before a guest can write (found by this test's first run): it is in the
	// record, with the schedule's class, keep count and a non-zero stamp, and
	// a cold open of its image succeeds.
	var first layout.Head
	poll(t, 120*time.Second, "the schedule's first snapshot never appeared in the record", func() bool {
		first = record()
		return len(first.Snapshots) == 1
	})
	var snapName string
	var snap layout.Snapshot
	for n, sn := range first.Snapshots {
		snapName, snap = n, sn
	}
	if snap.Meta.Class != layout.ClassScheduled || snap.Meta.Labels[retain.LabelScheduleKeep] != "3" || snap.Meta.CreatedNs == 0 || snap.Gen == 0 {
		t.Fatalf("the scheduled snapshot %q: class %q, keep label %q, created %d, generation %d; want the schedule's class, its keep count 3, a non-zero stamp and generation", snapName, snap.Meta.Class, snap.Meta.Labels[retain.LabelScheduleKeep], snap.Meta.CreatedNs, snap.Gen)
	}
	namedRef, _, err := cat.OpenNamed(ctx, "n1")
	if err != nil {
		t.Fatal(err)
	}
	coldStore, err := cat.Store(namedRef)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := layout.NewNamedReader(path.Join(env.chunkPath, layout.NamedObjectsDir), id, coldStore.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Open(ctx, snap.Root); err != nil {
		t.Fatalf("a cold open of the scheduled snapshot's image: %v", err)
	}
	t.Logf("NAMED-SNAPSHOT: the schedule's first snapshot %q came on its own at the attach, with no master (record generation %d)", snapName, first.Gen)

	// 1b. THE ENTRY's GATE: every mutation of a
	// named volume at the entry NAMES THE INCARNATION it is aimed at: the
	// record's id and the epoch of this start's claim, as its START LINE
	// prints it (the command line is not the token).
	// With no token, or with a previous incarnation's, it is refused with
	// ZERO effects (the record's bytes do not change) and a mismatch names
	// the current incarnation. With the right token: the schedule's "now"
	// makes a second snapshot whose image holds the guest's block, with no
	// master; the cut command is taken; a manual snapshot stays refused (the
	// stated limit: an operation by request id has no named form).
	names := path.Join(env.chunkPath, layout.NamedRecordDir)
	recEntry, err := layout.NamedRecordEntry("n1")
	if err != nil {
		t.Fatal(err)
	}
	recordBytes := func() []byte {
		t.Helper()
		e, err := client.LookupEntry(ctx, names, recEntry)
		if err != nil {
			t.Fatal(err)
		}
		return append(append([]byte(nil), e.Content...), e.Extended["swb.layout.gen"]...)
	}
	now := func(token string) (int, string) {
		t.Helper()
		body := `{"volumeID":"n1"}`
		if token != "" {
			body = `{"volumeID":"n1","at":"` + token + `"}`
		}
		resp, err := http.Post("http://"+h.statusAddr+"/chunk/schedule/now", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("the schedule's now: %v", err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
		return resp.StatusCode, string(b)
	}
	token := startIncarnation(t, vol)
	if want := fmt.Sprintf("%s,%d", rec.VolumeID, rec.Epoch); token != want {
		t.Fatalf("the start line prints incarnation %s; the record holds %s", token, want)
	}
	stale := fmt.Sprintf("%s,%d", id, rec.Epoch+6) // the right id, an epoch this process did not claim at
	untouched := recordBytes()
	if status, body := now(""); status != http.StatusConflict || !strings.Contains(body, "named_request_unchecked") {
		t.Fatalf("the schedule's now with no token: %d %s; want 409 named_request_unchecked", status, body)
	}
	if status, body := now(stale); status != http.StatusConflict || !strings.Contains(body, "named_incarnation_mismatch") || !strings.Contains(body, token) {
		t.Fatalf("the schedule's now with another incarnation's token: %d %s; want 409 named_incarnation_mismatch naming the current incarnation %s", status, body, token)
	}
	out, errOut, code = env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", h.statusAddr, "--timeout", "120s")
	if code == 0 || !strings.Contains(out+errOut, "named_request_unchecked") {
		t.Fatalf("the cut command with no token: exit %d: %s %s; want refused, named_request_unchecked", code, out, errOut)
	}
	out, errOut, code = env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", h.statusAddr, "--at", stale, "--timeout", "120s")
	if code == 0 || !strings.Contains(out+errOut, "named_incarnation_mismatch") {
		t.Fatalf("the cut command with another incarnation's token: exit %d: %s %s; want refused, named_incarnation_mismatch", code, out, errOut)
	}
	if !bytes.Equal(recordBytes(), untouched) {
		t.Fatal("a refused request at the entry changed the record")
	}
	// A scheduled snapshot is named by its SECOND, and an attempt whose name
	// exists is that snapshot's retry: a "now" in the same second as the
	// attach's own snapshot is served and makes nothing. So the request is
	// sent in a later second than that snapshot's name.
	poll(t, 10*time.Second, "the clock did not leave the first scheduled snapshot's second", func() bool {
		return "sched-"+time.Now().UTC().Format("20060102T150405Z") != snapName
	})
	if status, body := now(token); status != http.StatusOK || !strings.Contains(body, "no snapshot is promised") {
		t.Fatalf("the schedule's now with this incarnation's token: %d %s; want 200 queued, promising nothing", status, body)
	}
	var second layout.Snapshot
	var secondName string
	poll(t, 120*time.Second, "the schedule's now made no second snapshot in the record", func() bool {
		for n, sn := range record().Snapshots {
			if _, old := first.Snapshots[n]; !old {
				secondName, second = n, sn
				return true
			}
		}
		return false
	})
	img, err := reader.Open(ctx, second.Root)
	if err != nil {
		t.Fatalf("a cold open of the second snapshot's image: %v", err)
	}
	chunkRef, zero, err := img.Resolve(ctx, 0) // block 7 is in chunk 0
	if err != nil || zero {
		t.Fatalf("the second snapshot's image has no chunk 0 (zero %t): %v", zero, err)
	}
	chunk, err := reader.ReadRef(ctx, chunkRef)
	if err != nil || len(chunk) < 8*4096 || !bytes.Equal(chunk[7*4096:8*4096], block) {
		t.Fatalf("a cold read of the second snapshot's image: %d bytes, %v; want the guest's block at block 7", len(chunk), err)
	}
	out, errOut, code = env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", h.statusAddr, "--at", token, "--timeout", "120s")
	if code != 0 {
		t.Fatalf("the cut command with this incarnation's token: exit %d: %s %s", code, out, errOut)
	}
	out, errOut, code = env.h.run(t, "ops", "chunk", "snapshot", "--volume", "n1", "--status-addr", h.statusAddr, "--at", token, "--name", "s1", "--timeout", "60s")
	if code == 0 || !strings.Contains(out+errOut, "named_volume_unsupported") {
		t.Fatalf("a manual snapshot with this incarnation's token: exit %d: %s %s; want the stated limit (named_volume_unsupported)", code, out, errOut)
	}
	t.Logf("NAMED-ENTRY: with no token and with another incarnation's token every request was refused and the record's bytes did not change; with this incarnation's token (%s, from the start line) the schedule's now made %q with no master and its image holds the guest's block, and the cut command was taken; LIMIT: a manual snapshot is not made on a named volume", token, secondName)
	if n := masterConns.Load(); n != 0 {
		t.Fatalf("the listener where a master would stand counted %d connections after the entry's requests; want 0", n)
	}

	// 2. Stopped, and started again with the SAME --at: this copy's restart.
	vol.term(t, 60*time.Second)
	vol2 := h.start(t, "named-n1-again", h.volume, args("n1", at)...)
	c = dial(vol2)
	if got := c.read(t, 7, len(block)); !bytes.Equal(got, block) {
		t.Fatalf("after the restart the block does not read back; the record: %+v", record())
	}
	c.close()
	if rec = record(); rec.State != layout.StateLive || rec.Holder != "s1/r1" {
		t.Fatalf("the record after the restart: state %s holder %q; want Live, held by s1/r1", rec.State, rec.Holder)
	}
	if n := masterConns.Load(); n != 0 {
		t.Fatalf("the listener where a master would stand counted %d connections after the restart; want 0", n)
	}
	// A unit restart of the same copy keeps the token: the restart write is
	// not a claim, so the record's epoch, and the start line, are the same.
	if again := startIncarnation(t, vol2); again != token {
		t.Fatalf("after the restart of the same copy the start line prints incarnation %s; want the same %s", again, token)
	}
	out, errOut, code = env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", h.statusAddr, "--at", token, "--timeout", "120s")
	if code != 0 {
		t.Fatalf("after the restart of the same copy, the cut command with the same token: exit %d: %s %s; want it taken", code, out, errOut)
	}

	// 2b. THE RECORD IS TAKEN BY ANOTHER HOLDER while the named process runs
	// The old holder is IDLE: it learns at the one moment an idle
	// holder can, its MAINTENANCE PASS (run every 2 s here), which reads the
	// record once at its top: not the holder: no retention, nothing listed
	// or deleted, the fence, and THE PROCESS EXITS with the restartable 75
	// binding_lost: the unit would start it again, and that start
	// is refused for good (78): the record names another copy. The
	// record's bytes and the objects under the id do not change from the
	// takeover on.
	objects := func() string {
		t.Helper()
		var all []string
		var walk func(dir string)
		walk = func(dir string) {
			es, err := client.ListEntries(ctx, dir, "", "", 10000)
			if err != nil {
				t.Fatalf("list %s: %v", dir, err)
			}
			for _, e := range es {
				if e.IsDirectory {
					walk(path.Join(dir, e.Name))
				} else {
					all = append(all, path.Join(dir, e.Name))
				}
			}
		}
		walk(path.Join(env.chunkPath, layout.NamedObjectsDir, id.String()))
		return strings.Join(all, "\n")
	}
	taken := record()
	moved := taken
	moved.Epoch, moved.Holder, moved.ClaimID = taken.Epoch+1, "another-host/r1", "claim-of-another"
	if err := coldStore.UpdateHead(ctx, taken.Gen, moved, layout.CauseClaim); err != nil {
		t.Fatalf("the takeover of the record: %v", err)
	}
	afterTake, objectsAfterTake := recordBytes(), objects()
	select {
	case <-vol2.done:
	case <-time.After(60 * time.Second):
		t.Fatalf("the old holder is still running 60 s after the takeover (its maintenance pass runs every 2 s); its log ends:\n%s", vol2.tail(30))
	}
	var fenced *exec.ExitError
	if !errors.As(vol2.err, &fenced) || fenced.ExitCode() != 75 || !vol2.has("binding_lost") {
		t.Fatalf("the old holder ended with %v; want exit 75 binding_lost; its log ends:\n%s", vol2.err, vol2.tail(30))
	}
	if !bytes.Equal(recordBytes(), afterTake) || objects() != objectsAfterTake {
		t.Fatalf("after the old holder's pass and exit the record or the objects under the id changed; its log ends:\n%s", vol2.tail(30))
	}
	vol3 := h.start(t, "named-n1-after-the-takeover", h.volume, args("n1", at)...)
	select {
	case <-vol3.done:
	case <-time.After(90 * time.Second):
		t.Fatalf("the old holder started again is still running; its log ends:\n%s", vol3.tail(30))
	}
	var refusedAgain *exec.ExitError
	if !errors.As(vol3.err, &refusedAgain) || refusedAgain.ExitCode() != 78 {
		t.Fatalf("the old holder started again ended with %v; want exit 78 (the record names another copy); its log ends:\n%s", vol3.err, vol3.tail(30))
	}
	if !bytes.Equal(recordBytes(), afterTake) || objects() != objectsAfterTake {
		t.Fatal("after the old holder's refused restart the record or the objects under the id changed")
	}
	t.Logf("NAMED-TAKEN: the idle old holder learned at its maintenance pass: it exited 75 binding_lost with nothing deleted, its restart exited 78, and the record's bytes never changed")

	// 3. The name of a record with no birth.
	oldID, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cat.CreateVolume(ctx, chunkstore.VolumeRef{Name: "old", ID: oldID}, layout.Geometry{SizeBytes: 268435456, BlockSize: 4096, ChunkBytes: 4 << 20}); err != nil {
		t.Fatalf("the old-birth volume: %v", err)
	}
	old, err := client.LookupEntry(ctx, path.Join(env.chunkPath, layout.VolumeDir("old", oldID)), layout.HeadName)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := layout.NamedRecordEntry("old")
	if err != nil {
		t.Fatal(err)
	}
	if err := client.CreateEntry(ctx, names, &filerpb.Entry{Name: entry, Content: old.Content, Extended: old.Extended}, true); err != nil {
		t.Fatalf("plant the old-birth record at names/old: %v", err)
	}
	before, err := client.LookupEntry(ctx, names, entry)
	if err != nil {
		t.Fatal(err)
	}
	// What the store holds for the old-birth volume before the start: its
	// own directory's entries, and nothing under ids/<its id>/.
	oldDir := path.Join(env.chunkPath, layout.VolumeDir("old", oldID))
	oldObjects := path.Join(env.chunkPath, layout.NamedObjectsDir, oldID.String())
	listed := func(dir string) []string {
		t.Helper()
		es, err := client.ListEntries(ctx, dir, "", "", 1000)
		if err != nil {
			t.Fatalf("list %s: %v", dir, err)
		}
		var out []string
		for _, e := range es {
			out = append(out, fmt.Sprintf("%s/%d", e.Name, len(e.Content)))
		}
		return out
	}
	oldBefore, objectsBefore := listed(oldDir), listed(oldObjects)
	oldHead, err := client.LookupEntry(ctx, oldDir, layout.HeadName)
	if err != nil {
		t.Fatal(err)
	}
	refused := h.start(t, "named-old", h.volume, args("old", oldID.String()+",1")...)
	select {
	case <-refused.done:
	case <-time.After(60 * time.Second):
		t.Fatalf("the process given a record with no birth is still running; its log ends:\n%s", refused.tail(20))
	}
	var exit *exec.ExitError
	if !errors.As(refused.err, &exit) || exit.ExitCode() != 78 {
		t.Fatalf("the process given a record with no birth ended with %v; want exit 78 (not restarted); its log ends:\n%s", refused.err, refused.tail(20))
	}
	if !refused.has("named_open_refused") || !strings.Contains(refused.tail(40), "birth") {
		t.Fatalf("the refusal does not name its reason (named_open_refused, the missing birth); the log ends:\n%s", refused.tail(40))
	}
	after, err := client.LookupEntry(ctx, names, entry)
	if err != nil || !bytes.Equal(after.Content, before.Content) || !bytes.Equal(after.Extended["swb.layout.gen"], before.Extended["swb.layout.gen"]) {
		t.Fatalf("the refused start changed the planted record (%v)", err)
	}
	// BEFORE ANY SEED OR WRITE: zero objects under the id, the old-birth
	// volume's own directory and record as they were.
	if got := listed(oldObjects); len(objectsBefore) != 0 || len(got) != 0 {
		t.Fatalf("objects under ids/<the old-birth id>/: %v before, %v after the refused start; want none", objectsBefore, got)
	}
	if got := listed(oldDir); strings.Join(got, " ") != strings.Join(oldBefore, " ") {
		t.Fatalf("the old-birth volume's directory changed: %v, was %v", got, oldBefore)
	}
	if h, err := client.LookupEntry(ctx, oldDir, layout.HeadName); err != nil || !bytes.Equal(h.Content, oldHead.Content) || !bytes.Equal(h.Extended["swb.layout.gen"], oldHead.Extended["swb.layout.gen"]) {
		t.Fatalf("the old-birth volume's own record changed (%v)", err)
	}
	if !strings.Contains(refused.tail(40), "needs version 1 and its birth") {
		t.Fatalf("the refusal is not the read by name's own (needs version 1 and its birth); the log ends:\n%s", refused.tail(40))
	}
	if _, err := os.Stat(filepath.Join(base, oldID.String())); !os.IsNotExist(err) {
		t.Fatalf("the refused start left a local directory for the old-birth record (%v)", err)
	}
	if n := masterConns.Load(); n != 0 {
		t.Fatalf("the listener where a master would stand counted %d connections; want 0", n)
	}
}

// startIncarnation reads the incarnation a named process's start line prints
// ("durable recovered: named volume <n> opened at its record's version;
// incarnation <id>,<epoch>", and after a restore the same at the end of its
// longer line), waiting for the line.
func startIncarnation(t *testing.T, d *daemon) string {
	t.Helper()
	re := regexp.MustCompile(`durable recovered: named volume \S+ opened .*; incarnation ([0-9a-f]+,[0-9]+)`)
	var got string
	poll(t, 30*time.Second, "the named start line printed no incarnation", func() bool {
		b, _ := os.ReadFile(d.log)
		if m := re.FindAllSubmatch(b, -1); len(m) > 0 {
			got = string(m[len(m)-1][1])
			return true
		}
		return false
	})
	return got
}
