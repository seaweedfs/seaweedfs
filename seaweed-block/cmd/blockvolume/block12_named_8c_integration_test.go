//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
	"google.golang.org/protobuf/proto"
)

// Block 1.2 at process level, on NVMe/TCP loopback (ublk is a stated
// limit). A named volume's process that loses its binding exits 75
// binding_lost; the shipped unit (its settings read from the unit file)
// starts it again BY NAME with the same --at, and the opening decides from a
// fresh read: it serves only where the record is Live, names this host and
// this copy, and the local position is not behind; every other row is a
// final 78, which the unit does not restart.

// unitPolicy is the shipped unit's restart policy, read from its file.
type unitPolicy struct {
	prevent    map[int]bool
	restartSec time.Duration
	burst      int
	interval   time.Duration
}

func readUnitPolicy(t *testing.T) unitPolicy {
	t.Helper()
	f, err := os.Open(filepath.Join("..", "..", "deploy", "systemd", "sw-blockvolume@.service"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	u := unitPolicy{prevent: map[int]bool{}}
	restart := ""
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		k, v, ok := strings.Cut(strings.TrimSpace(sc.Text()), "=")
		if !ok {
			continue
		}
		switch k {
		case "Restart":
			restart = v
		case "RestartPreventExitStatus":
			for _, c := range strings.Fields(v) {
				n, err := strconv.Atoi(c)
				if err != nil {
					t.Fatalf("RestartPreventExitStatus=%q: %v", v, err)
				}
				u.prevent[n] = true
			}
		case "RestartSec":
			u.restartSec, err = time.ParseDuration(v)
		case "StartLimitBurst":
			u.burst, err = strconv.Atoi(v)
		case "StartLimitIntervalSec":
			var n int
			n, err = strconv.Atoi(v)
			u.interval = time.Duration(n) * time.Second
		}
		if err != nil {
			t.Fatalf("unit %s=%q: %v", k, v, err)
		}
	}
	if restart != "on-failure" || u.restartSec <= 0 || u.burst <= 0 || u.interval <= 0 || !u.prevent[78] {
		t.Fatalf("the unit's policy is not the one 8c is built on: Restart=%q %+v", restart, u)
	}
	return u
}

// namedUnit runs one named volume's process as the shipped unit does: the
// same arguments every start; after an exit it restarts unless the code is 0
// or prevented, or the start limit is reached (the unit is then failed).
type namedUnit struct {
	t      *testing.T
	env    *namedEnv
	policy unitPolicy
	args   []string
	starts []time.Time
	cur    *daemon
	exits  []int
}

func (u *namedUnit) start() {
	u.t.Helper()
	u.starts = append(u.starts, time.Now())
	u.cur = u.env.h.start(u.t, fmt.Sprintf("named-unit-%d", len(u.starts)), u.env.h.volume, u.args...)
}

// awaitExit waits for the current process to end and returns its code.
func (u *namedUnit) awaitExit(timeout time.Duration) int {
	u.t.Helper()
	err := u.cur.wait(timeout)
	var ee *exec.ExitError
	code := 0
	switch {
	case err == nil:
	case errors.As(err, &ee):
		code = ee.ExitCode()
	default:
		u.t.Fatalf("%s did not end within %s: %v; its log ends:\n%s", u.cur.name, timeout, err, u.cur.tail(30))
	}
	u.exits = append(u.exits, code)
	return code
}

// restart applies the unit's policy to the last exit: false when the unit
// does not start the process again (0, a prevented code, or the start limit);
// else it waits RestartSec and starts it.
func (u *namedUnit) restart() bool {
	u.t.Helper()
	code := u.exits[len(u.exits)-1]
	if code == 0 || u.policy.prevent[code] {
		return false
	}
	recent := 0
	for _, s := range u.starts {
		if time.Since(s) < u.policy.interval {
			recent++
		}
	}
	if recent >= u.policy.burst {
		return false
	}
	ctx, cancel := waits.Deadline(u.t, context.Background(), u.policy.restartSec)
	<-ctx.Done()
	cancel()
	u.start()
	return true
}

type namedEnv struct {
	h       *plannedHandoffHarness
	f       *faultFiler
	cat     *chunkstore.BCatalog
	path    string
	id      layout.VolumeID
	at      string
	root    string
	lockDir string
	filer   string
}

// namedCutDistanceBytes is the distance trigger for these processes: guest
// writes past it start a cut AUTOMATICALLY (a named volume's entry takes no
// name-only mutation; no write waits for it), the record write the store
// front can drop or refuse. namedGuestBlocks of 4 KiB pass it twice. The cut
// timer is off, so no other cut takes the fault.
const (
	namedCutDistanceBytes = 4 << 20
	namedGuestBlocks      = 2 * namedCutDistanceBytes / 4096
)

func startNamedEnv(t *testing.T) *namedEnv {
	t.Helper()
	if testListenHost() != "127.0.0.1" {
		t.Fatal("the causal filer front requires loopback")
	}
	h := newPlannedHandoffHarness(t)
	var f *faultFiler
	cluster := startWorkspaceWeedWith(t, t.TempDir(), w4WeedOpts{VolumeSizeLimitMB: 256, VolumeMax: 32,
		FilerBind: "127.0.0.2", FilerFront: func(c *w4WeedCluster) { f = newFaultFiler(t, c) }})
	e := &namedEnv{h: h, f: f, path: fmt.Sprintf("/named8c-%d", time.Now().UnixNano())}
	out, errOut, code := h.run(t, "ops", "chunk", "named-create", "--chunk-filer", cluster.filerGRPC, "--chunk-path", e.path, "--name", "n1", "--size-bytes", "268435456")
	var created map[string]any
	_ = json.Unmarshal([]byte(out), &created)
	if code != 0 || created["outcome"] != "CREATED" {
		t.Fatalf("named-create: exit %d: %s %s", code, out, errOut)
	}
	id, err := layout.ParseVolumeID(created["id"].(string))
	if err != nil {
		t.Fatal(err)
	}
	e.id, e.at = id, id.String()+",1"
	entry, err := layout.NamedRecordEntry("n1")
	if err != nil {
		t.Fatal(err)
	}
	f.id, f.dir, f.name = id, path.Join(e.path, layout.NamedRecordDir), entry
	client := cluster.client(t, e.path)
	if e.cat, err = chunkstore.NewBCatalog(client, client, e.path); err != nil {
		t.Fatal(err)
	}
	e.root, e.lockDir = filepath.Join(h.dir, "named-root"), filepath.Join(h.dir, "named-locks")
	for _, d := range []string{e.root, e.lockDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	e.filer = cluster.filerGRPC
	return e
}

func (e *namedEnv) args() []string {
	return []string{"--volume-lock-dir-test-only", e.lockDir, "--named-volume", "n1", "--at", e.at,
		"--server-id", "s1", "--replica-id", "r1",
		"--data-addr", e.h.dataAddr, "--ctrl-addr", e.h.ctrlAddr, "--status-addr", e.h.statusAddr,
		"--durable-root", e.root, "--durable-impl", "walstore-chunk",
		"--chunk-filer", e.filer, "--chunk-path", e.path,
		"--chunk-cut-distance-bytes", strconv.Itoa(namedCutDistanceBytes), "--chunk-capture-interval", "0", "--chunk-snapshot-schedule", "off",
		"--chunk-control-endpoint",
		"--nvme-listen", e.h.nvmeAddr, "--nvme-subsysnqn", plannedHandoffNQN}
}

func (e *namedEnv) unit(t *testing.T) *namedUnit {
	u := &namedUnit{t: t, env: e, policy: readUnitPolicy(t), args: e.args()}
	u.start()
	return u
}

// record reads the named record as the store holds it now.
func (e *namedEnv) record(t *testing.T) layout.Head {
	t.Helper()
	_, rec, err := e.cat.OpenNamed(context.Background(), "n1")
	if err != nil {
		t.Fatalf("the record of n1: %v", err)
	}
	return rec
}

// writeRecord writes the named record at the store as another writer would
// (conditional on the generation it read), after edit changes it.
func (e *namedEnv) writeRecord(t *testing.T, edit func(*layout.Head)) layout.Head {
	t.Helper()
	if err := e.writeRecordErr(edit); err != nil {
		t.Fatal(err)
	}
	return e.record(t)
}

// writeRecordErr is writeRecord without the test: the store front calls it
// from its own goroutine.
func (e *namedEnv) writeRecordErr(edit func(*layout.Head)) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := e.f.backend.LookupDirectoryEntry(ctx, &filerpb.LookupDirectoryEntryRequest{Directory: e.f.dir, Name: e.f.name})
	if err != nil {
		return err
	}
	g, err := strconv.ParseUint(string(r.Entry.Extended["swb.layout.gen"]), 10, 64)
	if err != nil {
		return err
	}
	h, _, err := layout.DecodeNamedHead(r.Entry.Content, g, nil)
	if err != nil {
		return err
	}
	edit(&h)
	raw, err := h.Encode()
	if err != nil {
		return err
	}
	en := r.Entry
	en.Content = raw
	en.Attributes.FileSize = uint64(len(raw))
	en.Extended["swb.layout.gen"] = []byte(strconv.FormatUint(g+1, 10))
	if _, err := e.f.backend.UpdateEntry(ctx, &filerpb.UpdateEntryRequest{Directory: e.f.dir, Entry: en,
		ExpectedExtended: map[string][]byte{"swb.layout.gen": []byte(strconv.FormatUint(g, 10))}}); err != nil {
		return fmt.Errorf("the record write: %w", err)
	}
	return nil
}

// dial waits for the unit's current process to serve NVMe.
func (e *namedEnv) dial(t *testing.T, u *namedUnit, timeout time.Duration) *nvmeInitiator {
	t.Helper()
	var c *nvmeInitiator
	poll(t, timeout, "the named volume never served NVMe; its log ends:\n"+u.cur.tail(40), func() bool {
		select {
		case <-u.cur.done:
			t.Fatalf("%s ended before it served: %v; its log ends:\n%s", u.cur.name, u.cur.err, u.cur.tail(40))
		default:
		}
		var err error
		c, err = dialNVMeErr(e.h.nvmeAddr, plannedHandoffNQN)
		return err == nil
	})
	return c
}

// guestWrites writes n 4 KiB blocks from lba, flushing every 64; it stops at
// the first failed write or flush and returns the acknowledged blocks (those
// written before a flush that succeeded).
func guestWrites(c *nvmeInitiator, lba uint64, n int, tag string) map[uint64][]byte {
	acked, _ := guestWritesTracked(c, lba, n, tag)
	return acked
}

// guestWritesTracked is guestWrites that also returns the blocks written but
// never covered by a successful flush (the batch in flight when it stopped).
func guestWritesTracked(c *nvmeInitiator, lba uint64, n int, tag string) (map[uint64][]byte, map[uint64][]byte) {
	acked := map[uint64][]byte{}
	batch := map[uint64][]byte{}
	for i := 0; i < n; i++ {
		b := []byte(strings.Repeat(fmt.Sprintf("%s-%08d|", tag, i), 4096/(len(tag)+10)+1)[:4096])
		if c.tryWrite(lba+uint64(i), b) != nil {
			break
		}
		batch[lba+uint64(i)] = b
		if len(batch) == 64 || i == n-1 {
			if c.tryFlush() != nil {
				break
			}
			for k, v := range batch {
				acked[k] = v
			}
			batch = map[uint64][]byte{}
		}
	}
	return acked, batch
}

// guestOutcome is how a guest loop ended: answered is a completion the
// target answered with a non-zero status (the refusal); other is any other
// error (a disconnect, a queue timeout, a malformed reply), never a refusal.
type guestOutcome struct {
	acked    int
	answered *nvmeStatusError
	other    error
	at       time.Duration // from the loop's start to the command that ended it
	ended    time.Time     // when that command ended
}

// closedByExit: the guest's connection closed when d's process closed them all to
// exit, not before it for a reason of its own. The process says so right after it
// begins, in UTC, so the guest can see the end a moment before that line's time.
func (o guestOutcome) closedByExit(d *daemon) bool {
	line := d.line("nvme: the target closes")
	if !connectionClosed(o.other) || len(line) < 26 {
		return false
	}
	closes, err := time.ParseInLocation("2006/01/02 15:04:05.000000", line[:26], time.UTC)
	return err == nil && o.ended.After(closes.Add(-time.Second))
}

// guestUntilRefused writes 4 KiB blocks from lba and flushes every 8 until a
// write or a flush fails or d passes.
func guestUntilRefused(c *nvmeInitiator, lba uint64, d time.Duration, tag string) guestOutcome {
	var o guestOutcome
	start := time.Now()
	end := func(err error) guestOutcome {
		o.ended = time.Now()
		o.at = o.ended.Sub(start)
		if !errors.As(err, &o.answered) {
			o.other = err
		}
		return o
	}
	for i := 0; time.Since(start) < d; i++ {
		b := []byte(strings.Repeat(fmt.Sprintf("%s-%08d|", tag, i), 4096/(len(tag)+10)+1)[:4096])
		if err := c.tryWrite(lba+uint64(i%namedGuestBlocks), b); err != nil {
			return end(err)
		}
		if i%8 == 7 {
			if err := c.tryFlush(); err != nil {
				return end(err)
			}
			o.acked++
		}
	}
	o.at = time.Since(start)
	return o
}

func checkAcked(t *testing.T, c *nvmeInitiator, acked map[uint64][]byte, when string) {
	t.Helper()
	for lba, b := range acked {
		got, err := c.tryRead(lba, len(b))
		if err != nil || string(got) != string(b) {
			t.Errorf("%s: acknowledged lba %d does not read back (err %v)", when, lba, err)
			return
		}
	}
}

// loseBinding arms the store front with plan, then writes guest blocks past
// the distance trigger with the guest attached, so the holder's own automatic record write
// meets the fault; it returns the acknowledged writes and the exit code.
func (e *namedEnv) loseBinding(t *testing.T, u *namedUnit, c *nvmeInitiator, tag string, plan ...headFault) (map[uint64][]byte, int) {
	t.Helper()
	e.f.arm(plan...)
	acked := guestWrites(c, 4096, namedGuestBlocks, tag)
	code := u.awaitExit(120 * time.Second)
	c.close()
	t.Logf("OBSERVED %s: process exit %d after %d acknowledged writes (the guest attached throughout); store front saw %v", tag, code, len(acked), e.f.log())
	return acked, code
}

// localBytes is the size of the local copy's files under the named volume's
// local root (the process's exit record beside it is not part of the copy).
func (e *namedEnv) localBytes() (files int, bytes int64) {
	_ = filepath.WalkDir(e.root, func(_ string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && !strings.HasPrefix(d.Name(), ".last-exit") {
			if fi, ierr := d.Info(); ierr == nil {
				files++
				bytes += fi.Size()
			}
		}
		return nil
	})
	return
}

// The binding is lost on a record that did NOT move (a dropped
// write, then its resend refused): exit 75 binding_lost; the unit starts the
// process again by name and it serves (the restart condition holds). The time
// from the exit to serving is printed; every acknowledged write reads back.
func TestBlock12Named8c_RestartConditionServes(t *testing.T) {
	e := startNamedEnv(t)
	u := e.unit(t)
	c := e.dial(t, u, 90*time.Second)
	before := e.record(t)
	acked, code := e.loseBinding(t, u, c, "t1", faultDropNoAnswer, faultRefuseNotFound)
	exitAt := time.Now()
	if code != 75 || !u.cur.has("binding_lost") {
		t.Fatalf("the lost binding ended the process with %d (want 75 binding_lost); its log ends:\n%s", code, u.cur.tail(30))
	}
	if after := e.record(t); after.Gen != before.Gen || after.State != layout.StateLive || after.ClaimID != before.ClaimID {
		t.Fatalf("the record moved: g%d %s %s -> g%d %s %s", before.Gen, before.State, before.ClaimID, after.Gen, after.State, after.ClaimID)
	}
	if !u.restart() {
		t.Fatalf("the unit did not restart exit %d", code)
	}
	c = e.dial(t, u, 90*time.Second)
	t.Logf("GUEST: exit-to-serving %s (RestartSec %s plus the start)", time.Since(exitAt).Round(100*time.Millisecond), u.policy.restartSec)
	checkAcked(t, c, acked, "after the restart")
	if got := guestWrites(c, 0, 1, "t1-after"); len(got) != 1 {
		t.Error("the restarted process refuses a guest write")
	}
	c.close()
	if rec := e.record(t); rec.State != layout.StateLive || rec.Holder != "s1/r1" || rec.ClaimID != before.ClaimID {
		t.Errorf("after the restart the record is %s held by %q copy %s; want Live, s1/r1, the same copy", rec.State, rec.Holder, rec.ClaimID)
	}
}

// The record is taken while the process runs (another
// copy), or an operator's detach lands while it is down: the restart reads it
// and ends with the final 78 opening_refused, which the unit does not restart;
// the restarted process writes no record and seeds nothing.
func TestBlock12Named8c_AnotherCopyOrDetachRefuses(t *testing.T) {
	for _, tc := range []struct {
		name string
		// taken: while running (another copy); else after the exit (a detach)
		taken bool
	}{{"another_copy", true}, {"detached_while_down", false}} {
		t.Run(tc.name, func(t *testing.T) {
			e := startNamedEnv(t)
			u := e.unit(t)
			c := e.dial(t, u, 90*time.Second)
			var code int
			if tc.taken {
				taken := e.writeRecord(t, func(h *layout.Head) {
					h.State, h.Holder, h.ClaimID, h.Epoch = layout.StateLive, "intruder/r1", "ffffffffffffffffffffffffffffffff", h.Epoch+1
				})
				if taken.State != layout.StateLive || taken.Holder != "intruder/r1" {
					t.Fatalf("setup: the taken record reads %q held by %q; want Live, intruder/r1", taken.State, taken.Holder)
				}
				_, code = e.loseBinding(t, u, c, "t2")
			} else {
				_, code = e.loseBinding(t, u, c, "t4", faultDropNoAnswer, faultRefuseNotFound)
			}
			if code != 75 || !u.cur.has("binding_lost") {
				t.Fatalf("exit %d; want 75 binding_lost; its log ends:\n%s", code, u.cur.tail(30))
			}
			if !tc.taken {
				// 1.2 has no operator detach of a named volume whose process
				// is down; the store is left as such a detach would leave it.
				e.writeRecord(t, func(h *layout.Head) { h.State = layout.StateDetached })
			}
			rec := e.record(t)
			files, bytes := e.localBytes()
			n := len(e.f.log())
			if !u.restart() {
				t.Fatal("the unit did not restart exit 75")
			}
			// A detached record at another version is refused at the read by
			// name (named_open_refused), another copy at the opening
			// (opening_refused): both final, before any write.
			if code := u.awaitExit(90 * time.Second); code != 78 || !(u.cur.has("reason=opening_refused") || u.cur.has("reason=named_open_refused")) {
				t.Fatalf("the restart over %s ended %d; want 78 opening_refused or named_open_refused; its log ends:\n%s", rec.State, code, u.cur.tail(30))
			}
			if u.restart() {
				t.Fatal("the unit restarted the final 78")
			}
			if late := e.f.log()[n:]; len(late) != 0 {
				t.Errorf("the refused restart wrote the record: %v", late)
			}
			if after := e.record(t); after.Gen != rec.Gen {
				t.Errorf("the record moved g%d -> g%d", rec.Gen, after.Gen)
			}
			if f2, b2 := e.localBytes(); f2 != files || b2 != bytes {
				t.Errorf("the refused restart changed the local copy: %d files %d bytes -> %d files %d bytes", files, bytes, f2, b2)
			}
			t.Logf("OBSERVED refusal: %s", u.cur.line("status=78"))
		})
	}
}

// This copy's own record write landed while its answer
// was lost or wrongly refused: the record is one write further and still
// names this host and copy. The binding is lost (75); the restart reads the
// record, finds it naming this copy with the local position not behind, and
// serves; every acknowledged write reads back.
func TestBlock12Named8c_OwnLandedWriteServes(t *testing.T) {
	for _, tc := range []struct {
		name string
		plan []headFault
	}{{"unknown_outcome", []headFault{faultApplyLoseReply, faultRefuseNotFound}}, {"wrongly_refused", []headFault{faultApplyRefuse}}} {
		t.Run(tc.name, func(t *testing.T) {
			e := startNamedEnv(t)
			u := e.unit(t)
			c := e.dial(t, u, 90*time.Second)
			before := e.record(t)
			acked, code := e.loseBinding(t, u, c, "t35", tc.plan...)
			rec := e.record(t)
			t.Logf("OBSERVED record g%d -> g%d (position %d -> %d), exit %d", before.Gen, rec.Gen, before.Position, rec.Position, code)
			if rec.Gen <= before.Gen || rec.ClaimID != before.ClaimID {
				t.Fatalf("this copy's write did not land: g%d copy %s -> g%d copy %s", before.Gen, before.ClaimID, rec.Gen, rec.ClaimID)
			}
			if code != 75 || !u.cur.has("binding_lost") {
				t.Fatalf("exit %d; want 75 binding_lost; its log ends:\n%s", code, u.cur.tail(30))
			}
			if !u.restart() {
				t.Fatal("the unit did not restart exit 75")
			}
			c = e.dial(t, u, 90*time.Second)
			checkAcked(t, c, acked, "after the restart")
			c.close()
			if now := e.record(t); now.State != layout.StateLive || now.ClaimID != before.ClaimID || now.Gen <= rec.Gen {
				t.Errorf("after the restart the record is %s copy %s g%d; want Live, this copy, past g%d (its restart write)", now.State, now.ClaimID, now.Gen, rec.Gen)
			}
		})
	}
}

// The store refuses every write: the binding is lost, then every
// start's opening write is refused (75 opening_stopped) until the unit's start
// limit; the unit is then failed. Nothing landed: the record is where it was.
// The last exit names the store's answer and the generation read.
func TestBlock12Named8c_StartLimitLeavesTheUnitFailed(t *testing.T) {
	e := startNamedEnv(t)
	u := e.unit(t)
	c := e.dial(t, u, 90*time.Second)
	before := e.record(t)
	plan := []headFault{faultDropNoAnswer}
	for i := 0; i < 64; i++ {
		plan = append(plan, faultRefuseNotFound)
	}
	_, code := e.loseBinding(t, u, c, "t8", plan...)
	if code != 75 {
		t.Fatalf("exit %d; want 75; its log ends:\n%s", code, u.cur.tail(30))
	}
	for u.restart() {
		if code := u.awaitExit(120 * time.Second); code != 75 || !u.cur.has("opening_stopped") {
			t.Fatalf("start %d ended %d; want 75 opening_stopped; its log ends:\n%s", len(u.starts), code, u.cur.tail(30))
		}
	}
	if len(u.starts) != u.policy.burst {
		t.Errorf("the unit started the process %d times; want its limit %d", len(u.starts), u.policy.burst)
	}
	if after := e.record(t); after.Gen != before.Gen {
		t.Errorf("a refused write landed: g%d -> g%d", before.Gen, after.Gen)
	}
	last := u.cur.line("opening_stopped")
	t.Logf("OBSERVED the unit failed after %d starts in %s; the last exit: %s", len(u.starts), time.Since(u.starts[0]).Round(time.Second), last)
	if !strings.Contains(last, "not found") || !strings.Contains(last, fmt.Sprintf("generation %d", before.Gen)) {
		t.Errorf("the last exit does not name the store's answer and the generation read (g%d): %s", before.Gen, last)
	}
}

// The record names this host and copy but the local copy is
// BEHIND it (an older copy of this lineage restored): the start ends with the
// final 78 naming both positions; it never serves and never seeds.
func TestBlock12Named8c_LocalBehindRefuses(t *testing.T) {
	e := startNamedEnv(t)
	u := e.unit(t)
	c := e.dial(t, u, 90*time.Second)
	c.close()
	u.cur.term(t, 60*time.Second)
	old := filepath.Join(e.h.dir, "named-root-old")
	if out, err := exec.Command("cp", "-a", e.root, old).CombinedOutput(); err != nil {
		t.Fatalf("keep the old copy: %v %s", err, out)
	}
	before := e.record(t)
	u.start()
	c = e.dial(t, u, 90*time.Second)
	_ = guestWrites(c, 4096, namedGuestBlocks, "t9") // past the distance trigger: the record moves
	c.close()
	poll(t, 60*time.Second, "the record never moved past the kept copy", func() bool { return e.record(t).Position > before.Position })
	u.cur.term(t, 60*time.Second)
	rec := e.record(t)
	if err := os.RemoveAll(e.root); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(old, e.root); err != nil {
		t.Fatal(err)
	}
	files, bytes := e.localBytes()
	n := len(e.f.log())
	u.start()
	if code := u.awaitExit(90 * time.Second); code != 78 || !u.cur.has("opening_refused") {
		t.Fatalf("the start over a copy behind the record ended %d; want 78 opening_refused; its log ends:\n%s", code, u.cur.tail(30))
	}
	line := u.cur.line("opening_refused")
	if !strings.Contains(line, "local root holds position") || !strings.Contains(line, fmt.Sprintf("HEAD published %d", rec.Position)) {
		t.Errorf("the refusal does not name both positions (the local one, and the record's %d): %s", rec.Position, line)
	}
	if late := e.f.log()[n:]; len(late) != 0 {
		t.Errorf("the refused start wrote the record: %v", late)
	}
	if f2, b2 := e.localBytes(); f2 != files || b2 != bytes {
		t.Errorf("the refused start changed the local copy: %d files %d bytes -> %d files %d bytes", files, bytes, f2, b2)
	}
	t.Logf("OBSERVED refusal: %s", line)
}

// This copy's record write is held by the store (unanswered, not
// applied) and lands only AFTER the restart: the binding is lost (75), the
// restart writes the record, and the held write, arriving late, fails its
// condition and changes nothing; the restarted process is the one server.
func TestBlock12Named8c_HeldWriteLandsAfterTheRestart(t *testing.T) {
	e := startNamedEnv(t)
	u := e.unit(t)
	c := e.dial(t, u, 90*time.Second)
	before := e.record(t)
	acked, code := e.loseBinding(t, u, c, "t7", faultHoldLate, faultRefuseNotFound)
	if code != 75 || !u.cur.has("binding_lost") {
		t.Fatalf("exit %d; want 75 binding_lost; its log ends:\n%s", code, u.cur.tail(30))
	}
	if !u.restart() {
		t.Fatal("the unit did not restart exit 75")
	}
	c = e.dial(t, u, 90*time.Second)
	restarted := e.record(t)
	answers := e.f.releaseHeld()
	after := e.record(t)
	t.Logf("OBSERVED record g%d before, g%d after the restart write, g%d after the held write landed late (answers %v)", before.Gen, restarted.Gen, after.Gen, answers)
	if len(answers) == 0 {
		t.Fatal("no record write was held")
	}
	for _, err := range answers {
		if err == nil {
			t.Errorf("a held write landed after the restart")
		}
	}
	if after.Gen != restarted.Gen || after.ClaimID != before.ClaimID {
		t.Errorf("the late write moved the record: g%d -> g%d", restarted.Gen, after.Gen)
	}
	checkAcked(t, c, acked, "after the late write")
	if got := guestWrites(c, 0, 1, "t7-after"); len(got) != 1 {
		t.Error("the restarted process refuses a guest write after the late write")
	}
	c.close()
}

// The binding is lost while a cut is in its uploading phase: its
// begin landed (the record names the open session), its uploads ran, and its
// commit was dropped and the resend refused: exit 75. The restart write ends
// that session; the next cut opens a NEW session at a generation above the
// restart write, and its commit names no object of the old session.
func TestBlock12Named8c_UploadingSessionEndsAtTheRestart(t *testing.T) {
	e := startNamedEnv(t)
	u := e.unit(t)
	c := e.dial(t, u, 90*time.Second)
	before := e.record(t)
	e.f.arm(faultNone, faultDropNoAnswer, faultRefuseNotFound)
	acked, pending := guestWritesTracked(c, 4096, namedGuestBlocks, "t6")
	code := u.awaitExit(120 * time.Second)
	c.close()
	t.Logf("OBSERVED t6: process exit %d after %d acknowledged writes and %d written but never flushed; store front saw %v", code, len(acked), len(pending), e.f.log())
	open := e.record(t)
	t.Logf("OBSERVED the record when the binding was lost: g%d activity %+v (before the cut g%d)", open.Gen, open.Activity, before.Gen)
	if open.Activity.Session == "" || open.Gen != before.Gen+1 {
		t.Fatalf("the cut's begin did not leave an open session: g%d -> g%d, activity %+v", before.Gen, open.Gen, open.Activity)
	}
	if code != 75 || !u.cur.has("binding_lost") {
		t.Fatalf("exit %d; want 75 binding_lost; its log ends:\n%s", code, u.cur.tail(30))
	}
	if !u.restart() {
		t.Fatal("the unit did not restart exit 75")
	}
	c = e.dial(t, u, 90*time.Second)
	restarted := e.record(t)
	// The next cut can already have begun its own session.
	if restarted.Activity.Session == open.Activity.Session || restarted.Gen <= open.Gen || restarted.ClaimID != open.ClaimID {
		t.Fatalf("after the restart write the record is g%d activity %+v copy %s; want the old session ended, past g%d, this copy", restarted.Gen, restarted.Activity, restarted.ClaimID, open.Gen)
	}
	checkAcked(t, c, acked, "after the restart")
	more := guestWrites(c, 8192, namedGuestBlocks, "t6-next") // past the distance trigger: the next cut
	c.close()
	poll(t, 60*time.Second, "the next cut never committed", func() bool {
		n := e.record(t)
		return n.Current != nil && n.Current.SessionGen > restarted.Gen
	})
	next := e.record(t)
	if next.Current == nil || next.Current.SessionGen <= restarted.Gen {
		t.Fatalf("the next commit's root %v; want a session above the restart write's g%d", next.Current, restarted.Gen)
	}
	ref, _, err := e.cat.OpenNamed(context.Background(), "n1")
	if err != nil {
		t.Fatal(err)
	}
	st, err := e.cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	raw, ok, err := st.Fetch(context.Background(), path.Join(e.path, ref.Dir(), next.Current.Path()))
	if err != nil || !ok {
		t.Fatalf("the next commit's root object: %t %v", ok, err)
	}
	root, err := layout.DecodeRoot(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, seg := range root.Segments {
		if seg.SessionGen == open.Gen {
			t.Errorf("the next commit names segment %s of the lost session (g%d)", seg, open.Gen)
		}
	}
	t.Logf("OBSERVED old session at g%d ended, the record then at g%d; the next commit's root %s names %d segments, none of the lost session", open.Gen, restarted.Gen, next.Current, len(root.Segments))
	c = e.dial(t, u, 30*time.Second)
	checkAcked(t, c, more, "after the next commit")
	// THE WHOLE VOLUME: every acknowledged block reads its bytes; every block
	// never written reads zero (the record's content before the lost
	// session); a block written but never flushed by the lost session is
	// reported as what it reads (its old content or its unflushed bytes).
	for k, v := range more {
		acked[k] = v
	}
	zero := make([]byte, 4096)
	var unflushedNew, unflushedOld int
	for lba := uint64(0); lba < 268435456/4096; lba++ {
		got, err := c.tryRead(lba, 4096)
		if err != nil {
			t.Fatalf("read block %d: %v", lba, err)
		}
		if w, ok := acked[lba]; ok {
			if !bytes.Equal(got, w) {
				t.Fatalf("acknowledged block %d does not read its bytes after the restart and the next commit", lba)
			}
			continue
		}
		if w, ok := pending[lba]; ok {
			switch {
			case bytes.Equal(got, w):
				unflushedNew++
			case bytes.Equal(got, zero):
				unflushedOld++
			default:
				t.Fatalf("unflushed block %d reads neither its old content nor its written bytes", lba)
			}
			continue
		}
		if !bytes.Equal(got, zero) {
			t.Fatalf("block %d, never written, does not read the record's content before the lost session (zero)", lba)
		}
	}
	c.close()
	t.Logf("OBSERVED t6 WHOLE VOLUME: %d blocks read; %d acknowledged read their bytes; every never-written block reads zero; of %d written-but-unflushed blocks %d read their written bytes and %d their old content", 268435456/4096, len(acked), len(pending), unflushedNew, unflushedOld)
}

// The record reads ABSENT at a restart (this
// host holds the copy): 75 named_record_absent with zero effects (no record
// write, the local copy unchanged); when the record is readable again the
// next start's restart write lands and it serves.
func TestBlock12Named8c_AbsentAtARestartWaits(t *testing.T) {
	e := startNamedEnv(t)
	u := e.unit(t)
	c := e.dial(t, u, 90*time.Second)
	acked, code := e.loseBinding(t, u, c, "ta", faultDropNoAnswer, faultRefuseNotFound)
	if code != 75 {
		t.Fatalf("exit %d; want 75; its log ends:\n%s", code, u.cur.tail(30))
	}
	ctx := context.Background()
	kept, err := e.f.backend.LookupDirectoryEntry(ctx, &filerpb.LookupDirectoryEntryRequest{Directory: e.f.dir, Name: e.f.name})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.f.backend.DeleteEntry(ctx, &filerpb.DeleteEntryRequest{Directory: e.f.dir, Name: e.f.name}); err != nil {
		t.Fatalf("take the record away: %v", err)
	}
	files, bytes := e.localBytes()
	n := len(e.f.log())
	if !u.restart() {
		t.Fatal("the unit did not restart exit 75")
	}
	if code := u.awaitExit(90 * time.Second); code != 75 || !u.cur.has("named_record_absent") {
		t.Fatalf("the restart over an absent record ended %d; want 75 named_record_absent; its log ends:\n%s", code, u.cur.tail(30))
	}
	if late := e.f.log()[n:]; len(late) != 0 {
		t.Errorf("the start over an absent record wrote: %v", late)
	}
	if f2, b2 := e.localBytes(); f2 != files || b2 != bytes {
		t.Errorf("the start over an absent record changed the local copy: %d files %d bytes -> %d files %d bytes", files, bytes, f2, b2)
	}
	t.Logf("OBSERVED absent: %s", u.cur.line("status=75"))
	if _, err := e.f.backend.CreateEntry(ctx, &filerpb.CreateEntryRequest{Directory: e.f.dir, Entry: kept.Entry}); err != nil {
		t.Fatalf("bring the record back: %v", err)
	}
	back := e.record(t)
	if !u.restart() {
		t.Fatal("the unit did not restart exit 75")
	}
	c = e.dial(t, u, 90*time.Second)
	checkAcked(t, c, acked, "after the record came back")
	c.close()
	if now := e.record(t); now.Gen <= back.Gen || now.ClaimID != back.ClaimID {
		t.Errorf("serving without its own restart write: g%d -> g%d copy %s", back.Gen, now.Gen, now.ClaimID)
	}
}

// A held write from BEFORE the exit lands
// FIRST: the old process's record write is held (unanswered, unapplied) and
// its resend refused: exit 75. The restart reads the record and builds its
// restart write on it; the held write lands just before that write arrives,
// so the restart's conditional write FAILS (75 opening_stopped). The unit's
// next start RE-READS and decides by the restart condition again (the record
// still names this host and copy, the local position not behind): it serves.
// One server at a time throughout; every acknowledged write reads back.
func TestBlock12Named8c_HeldWriteLandsBeforeTheRestartWrite(t *testing.T) {
	e := startNamedEnv(t)
	u := e.unit(t)
	c := e.dial(t, u, 90*time.Second)
	before := e.record(t)
	acked, code := e.loseBinding(t, u, c, "t7b", faultHoldLate, faultRefuseNotFound)
	if code != 75 || !u.cur.has("binding_lost") {
		t.Fatalf("exit %d; want 75 binding_lost; its log ends:\n%s", code, u.cur.tail(30))
	}
	if h := e.record(t); h.Gen != before.Gen {
		t.Fatalf("setup: the held write landed early: g%d -> g%d", before.Gen, h.Gen)
	}
	e.f.arm(faultHeldFirst) // the restart's write meets the held write landing first
	if !u.restart() {
		t.Fatal("the unit did not restart exit 75")
	}
	if code := u.awaitExit(90 * time.Second); code != 75 || !u.cur.has("opening_stopped") {
		t.Fatalf("the restart whose write met the late landing ended %d; want 75 opening_stopped; its log ends:\n%s", code, u.cur.tail(30))
	}
	landed := e.record(t)
	t.Logf("OBSERVED t7b: the held write landed first (g%d -> g%d, copy %s); the restart's conditional write failed: %s", before.Gen, landed.Gen, landed.ClaimID, u.cur.line("opening_stopped"))
	if landed.Gen <= before.Gen || landed.ClaimID != before.ClaimID || landed.State != layout.StateLive {
		t.Fatalf("after the late landing the record is %s g%d copy %s; want Live past g%d naming this copy", landed.State, landed.Gen, landed.ClaimID, before.Gen)
	}
	if !u.restart() {
		t.Fatal("the unit did not restart the opening's exit 75")
	}
	c = e.dial(t, u, 90*time.Second)
	checkAcked(t, c, acked, "after the re-read and the restart")
	c.close()
	if now := e.record(t); now.Gen <= landed.Gen || now.ClaimID != before.ClaimID {
		t.Errorf("serving without its own restart write after the re-read: g%d -> g%d copy %s", landed.Gen, now.Gen, now.ClaimID)
	}
	t.Logf("OBSERVED t7b: the third start re-read g%d and served by the restart condition (its restart write g%d); one server at a time", landed.Gen, e.record(t).Gen)
}

// incarnation is the "<id>,<epoch>" the process's start line prints.
func (u *namedUnit) incarnation() string {
	u.t.Helper()
	line := u.cur.line("; incarnation ")
	i := strings.Index(line, "; incarnation ")
	if i < 0 {
		u.t.Fatalf("no incarnation in the start line of %s", u.cur.name)
	}
	f := strings.Fields(line[i+len("; incarnation "):])
	if len(f) == 0 {
		u.t.Fatalf("malformed incarnation in %q", line)
	}
	return strings.Trim(f[0], `"`)
}

// coldImage opens the published image of root from the store with a fresh
// reader (not through the holder or its local copy).
func (e *namedEnv) coldImage(t *testing.T, root layout.RootName) *layout.Image {
	t.Helper()
	ref, _, err := e.cat.OpenNamed(context.Background(), "n1")
	if err != nil {
		t.Fatal(err)
	}
	st, err := e.cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	r, err := layout.NewNamedReader(path.Join(e.path, layout.NamedObjectsDir), e.id, st.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	img, err := r.Open(context.Background(), root)
	if err != nil {
		t.Fatalf("open the published image %s cold: %v", root, err)
	}
	return img
}

// The binding is lost while a
// cut's session is open; before the exit the guest writes blocks AFTER the
// lost session's barrier, some flushed and some not. After the 75 restart
// (no guest write at all) the next commit is taken. Then:
//
//	(1) the commit references NO object or barrier of the lost session's
//	    generation: every segment and every leaf generation, read COLD from
//	    the store;
//	(2) a fresh reader of the published image equals, on EVERY block, the
//	    local copy snapshotted with no write since the restart (its content
//	    at that commit's barrier);
//	(3) a flushed post-barrier block reads its new bytes; an unflushed one
//	    its old or its new bytes, never a third value, and the commit equals
//	    what the local copy holds.
//
// SWBLOCK_8C_MUTANT selects a TEST-ONLY INJECTION that must turn it RED:
// "leaf" swaps one leaf of the next commit for a lost-session chunk under a
// fresh segment (reaches (1)); "barrier" makes the next commit publish the
// lost session's barrier image while the local copy is ahead (reaches (2)).
func TestBlock12Named8c_TheNextCommitIsTheLocalCopyAtItsBarrier(t *testing.T) {
	mutant := os.Getenv("SWBLOCK_8C_MUTANT")
	e := startNamedEnv(t)
	u := e.unit(t)
	c := e.dial(t, u, 90*time.Second)
	base := guestWrites(c, 0, 256, "t6b-base")
	before := e.record(t)
	e.f.arm(faultNone, faultHoldLate, faultRefuseNotFound) // the begin lands; the commit is held; its resend refused
	trig := guestWrites(c, 4096, namedGuestBlocks, "t6b-trigger")
	var open layout.Head
	poll(t, 30*time.Second, "the lost cut's begin never landed", func() bool {
		open = e.record(t)
		return open.Activity.Session != ""
	})
	// The begin lands BEFORE the barrier (chunk_layer.go: the remote Begin,
	// then the barrier); the HELD COMMIT reaches the store front only after
	// the barrier and the uploads: wait for it, so every block below is
	// written after the lost session's barrier.
	poll(t, 30*time.Second, "the lost cut's commit never reached the store front (no barrier taken)", func() bool {
		return len(e.f.heldRequests()) > 0
	})
	// After the lost session's barrier: flushed, then unflushed blocks.
	flushed, unflushed := map[uint64][]byte{}, map[uint64][]byte{}
	for i := 0; i < 32; i++ {
		b := bytes.Repeat([]byte(fmt.Sprintf("t6b-flushed-%04d|", i)), 4096/17+1)[:4096]
		if c.tryWrite(uint64(30000+i), b) == nil {
			flushed[uint64(30000+i)] = b
		}
	}
	if c.tryFlush() != nil {
		t.Fatalf("setup: the flush of the post-barrier blocks failed (the process exited too early)")
	}
	for i := 0; i < 32; i++ {
		b := bytes.Repeat([]byte(fmt.Sprintf("t6b-unflush-%04d|", i)), 4096/17+1)[:4096]
		if c.tryWrite(uint64(31000+i), b) == nil {
			unflushed[uint64(31000+i)] = b
		}
	}
	if len(flushed) == 0 || len(unflushed) == 0 {
		t.Fatalf("setup: post-barrier blocks flushed %d, unflushed %d; both must be nonempty (the process exited before them)", len(flushed), len(unflushed))
	}
	code := u.awaitExit(120 * time.Second)
	c.close()
	lostGen := open.Gen
	held := e.f.heldRequests()
	t.Logf("OBSERVED t6b: the lost session %q at g%d (before g%d); after its barrier %d blocks flushed, %d written unflushed; exit %d; held writes %d",
		open.Activity.Session, lostGen, before.Gen, len(flushed), len(unflushed), code, len(held))
	if code != 75 || len(held) == 0 {
		t.Fatalf("setup: exit %d with %d held writes; want 75 and the held commit", code, len(held))
	}

	down := e.record(t) // the record while the process is down: "the next commit" is the first after it
	restartedCurrent := down.Current
	var substituted bool
	var mutantRoot *layout.RootName
	describe := func(r *filerpb.UpdateEntryRequest) string {
		g, _ := strconv.ParseUint(string(r.Entry.Extended["swb.layout.gen"]), 10, 64)
		h, _, err := layout.DecodeNamedHead(r.Entry.Content, g, nil)
		if err != nil {
			return fmt.Sprintf("g%d undecodable: %v", g, err)
		}
		return fmt.Sprintf("g%d activity %+v current %v position %d", g, h.Activity, h.Current, h.Position)
	}
	sent := func(m *filerpb.UpdateEntryRequest) {
		g, _ := strconv.ParseUint(string(m.Entry.Extended["swb.layout.gen"]), 10, 64)
		if h, _, err := layout.DecodeNamedHead(m.Entry.Content, g, nil); err == nil {
			mutantRoot = h.Current
		}
	}
	switch mutant {
	case "barrier":
		e.f.substitute = func(r *filerpb.UpdateEntryRequest) *filerpb.UpdateEntryRequest {
			if substituted || !isCommit(t, r, restartedCurrent) {
				return nil
			}
			substituted = true
			m := proto.Clone(held[0]).(*filerpb.UpdateEntryRequest)
			m.ExpectedExtended = r.ExpectedExtended
			m.Entry.Extended["swb.layout.gen"] = r.Entry.Extended["swb.layout.gen"]
			sent(m)
			t.Logf("MUTANT barrier: the next commit (%s) is replaced by the lost session's commit (%s)", describe(r), describe(m))
			return m
		}
	case "leaf":
		e.f.substitute = func(r *filerpb.UpdateEntryRequest) *filerpb.UpdateEntryRequest {
			if substituted || !isCommit(t, r, restartedCurrent) {
				return nil
			}
			substituted = true
			m := e.leafMutant(t, r, held[0], lostGen)
			if m != nil {
				sent(m)
				t.Logf("MUTANT leaf: the next commit (%s) is replaced by one with a lost-session leaf under a fresh segment (%s)", describe(r), describe(m))
			}
			return m
		}
	}
	if mutant != "" {
		e.f.arm(faultSubstitute, faultSubstitute, faultSubstitute, faultSubstitute, faultSubstitute, faultSubstitute, faultSubstitute, faultSubstitute)
	}
	if !u.restart() {
		t.Fatal("the unit did not restart exit 75")
	}
	c = e.dial(t, u, 90*time.Second)
	restarted := e.record(t)
	// The local copy with no guest write since the restart: its content at
	// the next commit's barrier.
	snap := make([][]byte, 268435456/4096)
	for lba := range snap {
		b, err := c.tryRead(uint64(lba), 4096)
		if err != nil {
			t.Fatalf("snapshot block %d: %v", lba, err)
		}
		snap[lba] = b
	}
	// THE NEXT COMMIT is the first after the restart (the attach may take it
	// before any explicit cut); no guest write has happened since the
	// restart, so the snapshot is the local copy at its barrier.
	var next layout.Head
	committed := func() bool {
		next = e.record(t)
		return next.Gen > down.Gen && next.Activity.Session == "" && next.Current != nil && (restartedCurrent == nil || *next.Current != *restartedCurrent)
	}
	if !committed() {
		if out, errOut, code := e.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", e.h.statusAddr, "--at", u.incarnation(), "--timeout", "60s"); code != 0 {
			t.Fatalf("the explicit cut: exit %d %s %s", code, out, errOut)
		}
		poll(t, 60*time.Second, "no commit after the restart", committed)
	}
	c.close()
	t.Logf("OBSERVED t6b: the next commit g%d root %s (the record when the restarted process served: g%d; the record while down: g%d; lost session g%d); the held lost write was %s", next.Gen, next.Current, restarted.Gen, down.Gen, lostGen, describe(held[0]))
	if mutant != "" && (mutantRoot == nil || *next.Current != *mutantRoot) {
		t.Fatalf("MUTANT %q NOT APPLIED: the published commit's root %v is not the mutant's %v", mutant, next.Current, mutantRoot)
	}

	img := e.coldImage(t, *next.Current)
	// (1) no object or barrier of the lost session's generation, cold.
	if next.Current.SessionGen == lostGen {
		t.Errorf("(1) the next commit's root is of the lost session's generation g%d", lostGen)
	}
	for shard, seg := range img.Root().Segments {
		if seg.SessionGen == lostGen {
			t.Errorf("(1) segment of shard %d is of the lost session's generation g%d", shard, lostGen)
		}
	}
	const chunkBlocks = 1024
	var leaves, lostRefs int
	for idx := uint64(0); idx < uint64(len(snap))/chunkBlocks; idx++ {
		ch, err := img.Chunk(context.Background(), idx)
		if err != nil {
			t.Fatalf("cold chunk %d: %v", idx, err)
		}
		if !ch.Zero {
			leaves++
			if ch.Ref.Chunk.SessionGen == lostGen {
				lostRefs++
				t.Errorf("(1) the leaf of chunk %d (%s) is of the lost session's generation g%d", idx, ch.Ref.Chunk, lostGen)
			}
		}
		// (2) the published image, cold, equals the local snapshot.
		for b := uint64(0); b < chunkBlocks; b++ {
			lba := idx*chunkBlocks + b
			got := make([]byte, 4096)
			if !ch.Zero {
				if len(ch.Data) < int((b+1)*4096) {
					t.Fatalf("cold chunk %d holds %d bytes", idx, len(ch.Data))
				}
				got = ch.Data[b*4096 : (b+1)*4096]
			}
			if !bytes.Equal(got, snap[lba]) {
				t.Fatalf("(2) block %d of the published image (cold) differs from the local copy at the commit's barrier", lba)
			}
		}
	}
	// (3) the post-barrier blocks.
	zero := make([]byte, 4096)
	for lba, b := range flushed {
		if !bytes.Equal(snap[lba], b) {
			t.Errorf("(3) flushed post-barrier block %d does not hold its new bytes", lba)
		}
	}
	var unNew, unOld int
	for lba, b := range unflushed {
		switch {
		case bytes.Equal(snap[lba], b):
			unNew++
		case bytes.Equal(snap[lba], zero):
			unOld++
		default:
			t.Errorf("(3) unflushed post-barrier block %d reads a third value", lba)
		}
	}
	for lba, b := range base {
		if !bytes.Equal(snap[lba], b) {
			t.Fatalf("acknowledged base block %d does not read back", lba)
		}
	}
	for lba, b := range trig {
		if !bytes.Equal(snap[lba], b) {
			t.Fatalf("acknowledged trigger block %d does not read back", lba)
		}
	}
	t.Logf("OBSERVED t6b: (1) the root %s (session g%d, not the lost g%d), %d leaves and %d segments read cold, %d leaves of g%d; (2) all %d blocks of the published image equal the local copy at the barrier; (3) %d flushed post-barrier blocks hold their new bytes; of %d unflushed, %d new and %d old, none a third value (mutant %q)",
		next.Current, next.Current.SessionGen, lostGen, leaves, len(img.Root().Segments), lostRefs, lostGen, len(snap), len(flushed), len(unflushed), unNew, unOld, mutant)
}

// isCommit: r is the named record's write that commits a new root (activity
// idle, Current moved past prev).
func isCommit(t *testing.T, r *filerpb.UpdateEntryRequest, prev *layout.RootName) bool {
	g, err := strconv.ParseUint(string(r.Entry.Extended["swb.layout.gen"]), 10, 64)
	if err != nil {
		return false
	}
	h, _, err := layout.DecodeNamedHead(r.Entry.Content, g, nil)
	if err != nil || h.Activity.Session != "" || h.Current == nil {
		return false
	}
	return prev == nil || *h.Current != *prev
}

// leafMutant rewrites the commit r so that one leaf of its root is the lost
// session's chunk of the same index (found in the held lost commit's root),
// under a fresh segment and a fresh root written to the store (TEST ONLY).
func (e *namedEnv) leafMutant(t *testing.T, r, lost *filerpb.UpdateEntryRequest, lostGen uint64) *filerpb.UpdateEntryRequest {
	ctx := context.Background()
	g, _ := strconv.ParseUint(string(r.Entry.Extended["swb.layout.gen"]), 10, 64)
	h, _, err := layout.DecodeNamedHead(r.Entry.Content, g, nil)
	if err != nil {
		t.Errorf("leaf mutant: decode the commit: %v", err)
		return nil
	}
	lg, _ := strconv.ParseUint(string(lost.Entry.Extended["swb.layout.gen"]), 10, 64)
	lh, _, err := layout.DecodeNamedHead(lost.Entry.Content, lg, nil)
	if err != nil || lh.Current == nil {
		t.Errorf("leaf mutant: decode the lost commit: %v", err)
		return nil
	}
	fresh, old := e.coldImage(t, *h.Current), e.coldImage(t, *lh.Current)
	for shard := range old.Root().Segments {
		lseg, ok, err := old.Segment(ctx, shard)
		if err != nil || !ok {
			continue
		}
		for idx, ref := range lseg.Chunks {
			if ref.Chunk.SessionGen != lostGen {
				continue
			}
			seg, _, err := fresh.Segment(ctx, shard)
			if err != nil {
				t.Errorf("leaf mutant: the fresh segment: %v", err)
				return nil
			}
			chunks := map[uint64]layout.Ref{}
			for k, v := range seg.Chunks {
				chunks[k] = v
			}
			chunks[idx] = ref
			sn, sraw, err := layout.NameSegmentAt(layout.Segment{Shard: shard, Chunks: chunks}, h.Current.SessionGen)
			if err != nil {
				t.Errorf("leaf mutant: name the segment: %v", err)
				return nil
			}
			root := layout.Root{Segments: map[uint64]layout.SegName{}}
			for k, v := range fresh.Root().Segments {
				root.Segments[k] = v
			}
			root.Segments[shard] = sn
			rn, rraw, err := layout.NameRootAt(root, h.Current.SessionGen)
			if err != nil {
				t.Errorf("leaf mutant: name the root: %v", err)
				return nil
			}
			ref2, _, _ := e.cat.OpenNamed(ctx, "n1")
			st, _ := e.cat.Store(ref2)
			if err := st.Create(ctx, sn.Path(), sraw, "mutant"); err != nil && !errors.Is(err, layout.ErrExists) {
				t.Errorf("leaf mutant: write the segment: %v", err)
				return nil
			}
			if err := st.Create(ctx, rn.Path(), rraw, "mutant"); err != nil && !errors.Is(err, layout.ErrExists) {
				t.Errorf("leaf mutant: write the root: %v", err)
				return nil
			}
			h.Current = &rn
			raw, err := h.Encode()
			if err != nil {
				t.Errorf("leaf mutant: encode: %v", err)
				return nil
			}
			m := proto.Clone(r).(*filerpb.UpdateEntryRequest)
			m.Entry.Content = raw
			m.Entry.Attributes.FileSize = uint64(len(raw))
			return m
		}
	}
	t.Errorf("leaf mutant: the lost session's root holds no chunk of g%d", lostGen)
	return nil
}
