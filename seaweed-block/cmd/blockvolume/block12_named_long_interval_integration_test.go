//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// A VOLUME WITH A CHECKPOINT EVERY HOUR IS KILLED AFTER 40 MINUTES with
// acknowledged writes that no checkpoint holds, and started again: its first
// automatic checkpoint is DUE within 5 min + 10 s of the first served I/O. The
// instant at which that checkpoint fixed its contents is judged: it is never
// before the due time. The time of the commit is printed, not judged. It runs
// for 46 minutes: only with SWBLOCK_LONG_INTERVAL_ROW=1.
func TestBlock12Named_AnHourlyVolumeSavesSoonAfterAKill(t *testing.T) {
	if os.Getenv("SWBLOCK_LONG_INTERVAL_ROW") != "1" {
		t.Skip("SWBLOCK_LONG_INTERVAL_ROW=1 runs it (46 minutes)")
	}
	const up, within, commitWait = 40 * time.Minute, 5*time.Minute + 10*time.Second, 90 * time.Second
	p := newNamedProc(t)
	a := p.own()
	args := p.args("s1", p.base, a, "--chunk-capture-interval", "1h", "--chunk-snapshot-schedule", "off")
	vol := p.h.start(t, "named-hourly", p.h.volume, args...)
	c := p.serve(t, vol, a.nvme)
	started := time.Now()
	guestWriteAndCut(t, p, vol, c, a.status, 22)
	saved := firstCommitted(t, p)

	// One acknowledged write a minute; the record must not move.
	want := map[uint64][]byte{}
	next := uint64(40)
	poll(t, up+time.Minute, "the 40 minutes before the kill", func() bool {
		if due := started.Add(time.Duration(next-39) * time.Minute); time.Now().After(due) {
			block := bytes.Repeat([]byte(fmt.Sprintf("hourly-write-%03d", next)), 4096/16)
			c.write(t, next, block)
			c.flush(t)
			want[next] = block
			next++
		}
		return time.Since(started) >= up
	})
	if rec := p.record(t); rec.Position != saved.Position || *rec.Current != *saved.Current {
		t.Fatalf("a checkpoint was committed before the kill (position %d to %d): the kill leaves nothing unsaved", saved.Position, rec.Position)
	}
	c.close()
	vol.kill(t)

	back := p.h.start(t, "named-hourly-again", p.h.volume, args...)
	c = p.serveTimed(t, back, a.nvme)
	served := time.Now()
	var cut layout.Head
	poll(t, within+commitWait, fmt.Sprintf("no committed checkpoint within %s of the first served I/O after the kill (T = 1 h)", within+commitWait), func() bool {
		select {
		case <-back.done:
			t.Fatalf("the process ended while its first checkpoint was awaited (%v); its log ends:\n%s", back.err, back.tail(30))
		default:
		}
		cut = p.record(t)
		return cut.Current != nil && *cut.Current != *saved.Current && cut.Position > saved.Position
	})
	committed := time.Since(served)
	var fixed time.Duration
	var st namedChunkStats
	poll(t, 30*time.Second, "the status never showed the checkpoint", func() bool {
		st = readNamedChunkStats(t, a.status)
		fixed = time.Unix(0, st.UnprotectedSinceNs).Sub(served)
		return st.UnprotectedSinceNs != 0
	})
	if fixed > within {
		t.Fatalf("the first checkpoint after the kill fixed its contents %.0f s after the first served I/O; want it due within %s", fixed.Seconds(), within)
	}
	for lba, block := range want {
		if got := c.read(t, lba, len(block)); !bytes.Equal(got, block) {
			t.Fatalf("block %d, acknowledged before the kill, does not read back", lba)
		}
	}
	c.close()
	p.noMaster(t)
	t.Logf("NAMED-HOURLY: T = 1 h, killed after %s with %d unsaved writes; the first checkpoint after the start was due no later than %.0f s after the first served I/O and committed %.0f s after it (position %d to %d, started by %v); every write reads back", up, len(want), fixed.Seconds(), committed.Seconds(), saved.Position, cut.Position, st.CutsStarted)
}
