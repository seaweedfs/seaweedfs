//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// THE ONLY WALL: local space. The filesystem of the named
// volume's data root (SWBLOCK_P25_ROOT) is made small OUTSIDE this test (a
// ballast file leaves a stated free space; SWBLOCK_P25_BALLAST names it); the
// store and this harness live on ANOTHER filesystem (the store's own volume
// server refuses to write below 1% free, which is not the wall measured). A live named process serves an 8 GiB volume;
// the store goes away; the guest writes NEW blocks until the wall: the error
// or wait it sees and the seconds until it are printed; the process stays up
// (its id unchanged). The store returns: a cut commits with no command (the
// timer at its 5 minutes), and a guest write is acknowledged again: each
// printed.
func TestBlock12Named_P25_TheOnlyWallIsLocalSpace(t *testing.T) {
	ballast, parent := os.Getenv("SWBLOCK_P25_BALLAST"), os.Getenv("SWBLOCK_P25_ROOT")
	if ballast == "" || parent == "" {
		t.Skip("P25 runs only where its ballast was staged (SWBLOCK_P25_BALLAST) beside the volume's data root (SWBLOCK_P25_ROOT); the store lives on another filesystem")
	}
	// The test owns ONLY a private child of the directory it is given: it
	// creates it and removes it, and never anything else there. A sibling
	// placed before the run proves it.
	root, err := os.MkdirTemp(parent, "p25-root-")
	if err != nil {
		t.Fatalf("the private data root under %s: %v", parent, err)
	}
	sibling, err := os.CreateTemp(parent, "p25-sibling-")
	if err != nil {
		t.Fatal(err)
	}
	_ = sibling.Close()
	t.Cleanup(func() {
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove the private data root %s: %v", root, err)
		}
		if _, err := os.Stat(sibling.Name()); err != nil {
			t.Errorf("the sibling %s did not survive the test's cleanup: %v", sibling.Name(), err)
		}
		_ = os.Remove(sibling.Name())
	})
	const interval, margin = 5 * time.Minute, 90 * time.Second
	const size = 8 << 30
	p := newNamedProc(t)
	out, errOut, code := p.h.run(t, "ops", "chunk", "named-create", "--chunk-filer", p.env.cluster.filerGRPC, "--chunk-path", p.env.chunkPath, "--name", "big", "--size-bytes", "8589934592")
	var created map[string]any
	_ = json.Unmarshal([]byte(out), &created)
	if code != 0 || created["outcome"] != "CREATED" {
		t.Fatalf("named-create big: exit %d: %s %s", code, out, errOut)
	}
	id, err := layout.ParseVolumeID(created["id"].(string))
	if err != nil {
		t.Fatal(err)
	}
	a := p.own()
	args := p.args("s1", root, a, "--chunk-capture-interval", "5m")
	for i := range args {
		switch args[i] {
		case "n1":
			args[i] = "big"
		case p.at:
			args[i] = id.String() + ",1"
		}
	}
	if st, err := os.Stat(ballast); err != nil {
		t.Fatalf("the ballast %s: %v", ballast, err)
	} else {
		t.Logf("P25 the ballast %s holds %d bytes", ballast, st.Size())
	}
	freeAtStart := freeBytes(t, root)
	vol := p.h.start(t, "named-p25", p.h.volume, args...)
	pid := vol.proc.Pid
	c := p.serve(t, vol, a.nvme)
	freeOpen := freeBytes(t, root)
	t.Logf("P25 free space of the data root's filesystem: %d bytes before the start, %d once it serves (the reserve R is 1 GiB)", freeAtStart, freeOpen)

	before := p.recordOf(t, "big") // the baseline, read while the store is up
	// The write size: 32 KiB, the largest transfer the target takes (its
	// default MDTS). A refused probe is a failure, not a fallback: a refused
	// size must not pose as the wall, and the connection after it is not
	// trusted.
	blk := 32 << 10
	if err := c.tryWrite(0, make([]byte, blk)); err != nil {
		t.Fatalf("P25 the probe write of %d bytes: %v", blk, err)
	}
	if err := c.tryFlush(); err != nil {
		t.Fatalf("P25 the probe flush: %v", err)
	}
	// THE OPEN CHECK IS ADVISORY (the local copy is sparse): the wall an
	// agent host meets is space TAKEN AFTER OPEN by another tenant of the
	// filesystem. A second ballast inside this test's own child directory
	// takes it, leaving the reserve R (1 GiB) + 2 GiB.
	second := filepath.Join(root, "p25-second-ballast")
	keep := int64(3 << 30)
	if have := freeBytes(t, root); have > keep {
		f, err := os.Create(second)
		if err != nil {
			t.Fatal(err)
		}
		if err := syscall.Fallocate(int(f.Fd()), 0, 0, have-keep); err != nil {
			_ = f.Close()
			t.Fatalf("the second ballast: %v", err)
		}
		_ = f.Close()
	}
	ballastAt := time.Now()
	t.Logf("P25 after open: a second ballast (this test's own) leaves %d bytes free; write size %d", freeBytes(t, root), blk)
	p.env.cluster.stopProc(t, "filer")
	stopped := time.Now()
	var wrote int64
	var wall error
	var wallLBA uint64
	var wallBlock []byte
	var wallOp string
	var wallTime time.Time
	// EVERY acknowledged block, by its hash: a write counts once its Write is
	// acknowledged, before its Flush; the probe (lba 0, zeros) is one of them.
	acked := map[uint64][32]byte{0: sha256.Sum256(make([]byte, blk))}
	var wallAt time.Duration
	var longest time.Duration
	step := uint64(blk / 4096)
	for lba := step; lba+step <= uint64(size/4096); lba += step {
		b := bytes.Repeat([]byte(fmt.Sprintf("p25-%012d|", lba)), blk/17+1)[:blk]
		began := time.Now()
		op := "write"
		err := c.tryWrite(lba, b)
		if err == nil {
			wrote += int64(blk)
			acked[lba] = sha256.Sum256(b)
			op = "flush"
			err = c.tryFlush()
		}
		if d := time.Since(began); d > longest {
			longest = d
		}
		if err != nil {
			wall, wallAt, wallLBA, wallBlock, wallOp, wallTime = err, time.Since(stopped), lba, b, op, time.Now()
			break
		}
	}
	freeAtWall := freeBytes(t, root)
	t.Logf("P25 THE WALL: after %d bytes acknowledged (%.1f s after the store left) the guest saw: %v; the longest write+flush before it %s; free space now %d bytes",
		wrote, wallAt.Seconds(), wall, longest, freeAtWall)
	if wall == nil {
		t.Fatalf("the guest wrote the whole %d-byte volume with the store away and met no wall (free %d -> %d)", int64(size), freeOpen, freeAtWall)
	}
	if wrote == 0 {
		t.Fatalf("the guest's first write after the store left already met the wall (%v): no write was acknowledged before it, so nothing is measured", wall)
	}
	// THE WALL IS ATTRIBUTED, not inferred from low space: the guest's error
	// is a device status (not a transport error or a timeout), and the
	// process logged the no-space cause (ENOSPC) for it.
	var status *nvmeStatusError
	if !errors.As(wall, &status) {
		t.Fatalf("the guest's error is not a device status (a transport error or a timeout, not the wall): %v", wall)
	}
	// The last checkpoint advance, read once, bounded, from the process's own
	// status before room is made: a checkpoint that advances is counted, not
	// logged, so the log's silence says nothing.
	lastAdvance := func() time.Time {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+a.status+"/status/durable?volume=big", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("P25 GET /status/durable at the wall: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("P25 GET /status/durable at the wall: HTTP %d", resp.StatusCode)
		}
		var body struct {
			Volumes []struct {
				VolumeID              string
				CheckpointPersistence *struct{ LastAdvance *time.Time }
			}
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatalf("P25 decode /status/durable at the wall: %v", err)
		}
		var found []time.Time
		for _, v := range body.Volumes {
			if v.VolumeID != "big" {
				continue
			}
			if v.CheckpointPersistence == nil || v.CheckpointPersistence.LastAdvance == nil {
				t.Fatalf("P25 /status/durable at the wall: volume big has no CheckpointPersistence.LastAdvance")
			}
			found = append(found, *v.CheckpointPersistence.LastAdvance) // only an explicit zero means none
		}
		if len(found) != 1 {
			t.Fatalf("P25 /status/durable at the wall: %d volumes big (want exactly one; %d volumes)", len(found), len(body.Volumes))
		}
		return found[0]
	}()
	// The wall's cause, from the process's OWN LINE for the failing
	// operation ("nvme: Write failed ... lba=<the wall's lba>" or "nvme: Flush
	// failed"), logged in [failure - 5 s, failure]: either it names "no space
	// left on device", or it is a Write answered Namespace Not Ready
	// (sct=0x0 sc=0x82) for a full WAL ("WAL region full") AND the
	// flusher logged "local disk full, retrying ... no space left on device"
	// after the second ballast, before the failure and after the last
	// checkpoint advance (this process serves the one volume, big). The log's
	// times are UTC; every time here is compared as an instant and printed in
	// UTC. Missing evidence is an unknown cause.
	failed := "nvme: Flush failed"
	if wallOp == "write" {
		failed = "nvme: Write failed"
	}
	logBytes, err := os.ReadFile(vol.log)
	if err != nil {
		t.Fatal(err)
	}
	cause := func(logBytes []byte, lastAdvance time.Time) (own, flusher, why string) {
		after := ballastAt
		if lastAdvance.After(after) {
			after = lastAdvance
		}
		for _, line := range strings.Split(string(logBytes), "\n") {
			if len(line) < 26 {
				continue
			}
			at, perr := time.ParseInLocation("2006/01/02 15:04:05.000000", line[:26], time.UTC) // the process stamps its log in UTC (internal/logging), whatever the box's time zone
			if perr != nil {
				continue
			}
			if strings.Contains(line, "storage: flusher: local disk full, retrying") && strings.Contains(line, "no space left on device") && at.After(after) && !at.After(wallTime) {
				flusher = strings.TrimSpace(line)
			}
			if !strings.Contains(line, failed) || at.Before(wallTime.Add(-5*time.Second)) || at.After(wallTime) {
				continue
			}
			if wallOp == "write" && !strings.Contains(line, fmt.Sprintf(" lba=%d ", wallLBA)) {
				continue
			}
			own = strings.TrimSpace(line)
		}
		switch {
		case own != "" && strings.Contains(own, "no space left on device"):
			why = "names no space"
		case own != "" && wallOp == "write" && strings.Contains(own, " sct=0x0 sc=0x82 ") && strings.Contains(own, "WAL region full") && flusher != "":
			why = "a Write refused by the WAL's admission, the flusher's full disk after the second ballast and the last checkpoint advance"
		}
		return own, flusher, why
	}
	own, flusher, why := cause(logBytes, lastAdvance)
	if why != "" {
		t.Logf("P25 THE WALL'S CAUSE: the guest's %s of lba %d failed at %s UTC with %v: %s; the process's own line: %s; the flusher's line: %q; the second ballast at %s UTC, the last checkpoint advance %s", wallOp, wallLBA, wallTime.UTC().Format("15:04:05.000000"), wall, why, own, flusher, ballastAt.UTC().Format("15:04:05.000000"), map[bool]string{true: "none", false: lastAdvance.UTC().Format("15:04:05.000000") + " UTC"}[lastAdvance.IsZero()])
	} else {
		t.Errorf("P25 CAUSE UNKNOWN: the guest's %s of lba %d failed at %s UTC with %v; the process's own %q line in [failure - 5 s, failure]: %q; the flusher's full-disk line after the second ballast (%s UTC) and the last checkpoint advance (%v): %q (free %d)", wallOp, wallLBA, wallTime.UTC().Format("15:04:05.000000"), wall, failed, own, ballastAt.UTC().Format("15:04:05.000000"), lastAdvance.UTC(), flusher, freeAtWall)
	}
	select {
	case <-vol.done:
		t.Fatalf("the process did not stay up at the wall (%v); its log ends:\n%s", vol.err, vol.tail(30))
	default:
	}
	// The process is still up and serves READS; EVERY acknowledged write is
	// still in the local copy.
	var unreadable int
	for lba, h := range acked {
		if got, err := c.tryRead(lba, blk); err != nil || sha256.Sum256(got) != h {
			unreadable++
		}
	}
	t.Logf("P25 AT THE WALL: the process up (pid %d); of ALL %d acknowledged writes (%d bytes), %d unreadable (want 0)", vol.proc.Pid, len(acked), int64(len(acked))*int64(blk), unreadable)
	if unreadable != 0 {
		t.Errorf("acknowledged data became unreadable at the wall")
	}
	// SPACE RETURNS (the other tenant's ballast removed), the store still
	// away: does the exact failed write land with NO restart?
	if err := os.Remove(second); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	spaceBack := time.Now()
	var landedNoStore time.Duration
	poll(t, 2*time.Minute, "the write that met the wall never landed after space returned (the store still away)", func() bool {
		if c.tryWrite(wallLBA, wallBlock) != nil || c.tryFlush() != nil {
			return false
		}
		landedNoStore = time.Since(spaceBack)
		return true
	})
	t.Logf("P25 SPACE RETURNED (the store still away): the write that met the wall landed %.1f s later, the same process (pid %d), free now %d bytes", landedNoStore.Seconds(), vol.proc.Pid, freeBytes(t, root))
	// With room made and the store still away: EVERY acknowledged block and
	// the retried one read back.
	acked[wallLBA] = sha256.Sum256(wallBlock)
	unreadable = 0
	for lba, h := range acked {
		if got, err := c.tryRead(lba, blk); err != nil || sha256.Sum256(got) != h {
			unreadable++
		}
	}
	t.Logf("P25 AFTER ROOM, BEFORE THE STORE: of %d distinct ranges including the retry, %d unreadable (want 0)", len(acked), unreadable)
	if unreadable != 0 {
		t.Errorf("acknowledged data became unreadable after room was made")
	}
	if vol.proc.Pid != pid {
		t.Fatalf("the process id changed: %d -> %d", pid, vol.proc.Pid)
	}

	p.env.cluster.restartProc(t, "filer")
	w4WaitTCP(t, p.env.cluster.filerGRPC, 60*time.Second)
	returned := time.Now()
	var cut layout.Head
	poll(t, interval+margin, fmt.Sprintf("no committed cut within %s of the store's return", interval+margin), func() bool {
		select {
		case <-vol.done:
			t.Fatalf("the process ended (%v); its log ends:\n%s", vol.err, vol.tail(30))
		default:
		}
		cut = p.recordOf(t, "big")
		return cut.Position > before.Position
	})
	cutAt := time.Since(returned)
	freeAfterCut := freeBytes(t, root)
	// The EXACT write that met the wall (the same new block) is retried after
	// the automatic commit, until it lands.
	var resumedAt time.Duration
	poll(t, 5*time.Minute, "the write that met the wall never landed after the store's return and the cut", func() bool {
		if c.tryWrite(wallLBA, wallBlock) != nil || c.tryFlush() != nil {
			return false
		}
		resumedAt = time.Since(returned)
		return true
	})
	if got, err := c.tryRead(wallLBA, len(wallBlock)); err != nil || !bytes.Equal(got, wallBlock) {
		t.Fatalf("the retried block at lba %d does not read back (err %v)", wallLBA, err)
	}
	t.Logf("P25 AFTER THE WALL: the store back at t0; a committed cut with no command at t0 + %.1f s (position %d -> %d); free space at the wall %d bytes, after the cut %d bytes; THE WRITE THAT MET THE WALL (lba %d) landed at t0 + %.1f s and reads back; free space now %d bytes; the same process (pid %d)",
		cutAt.Seconds(), before.Position, cut.Position, freeAtWall, freeAfterCut, wallLBA, resumedAt.Seconds(), freeBytes(t, root), pid)
	c.close()
}

// recordOf reads the named record of name as the store holds it now.
func (p *namedProc) recordOf(t *testing.T, name string) layout.Head {
	t.Helper()
	_, rec, err := p.cat.OpenNamed(context.Background(), name)
	if err != nil {
		t.Fatalf("the record of %s: %v", name, err)
	}
	return rec
}
