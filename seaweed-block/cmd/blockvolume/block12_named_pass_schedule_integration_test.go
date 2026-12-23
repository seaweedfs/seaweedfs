//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// reachedAndBlock walks EVERY image the record names, from the store alone:
// the current one and each snapshot's. It returns how many DISTINCT objects
// those images reach (each root, its segments and the chunks they name: what
// a cleaning must keep), how many snapshots the record names, and the bytes
// of block lba of the CURRENT image as a cold reader reads them.
func (p *namedProc) reachedAndBlock(t *testing.T, lba uint64) (reached, snapshots int, block []byte) {
	t.Helper()
	ctx := context.Background()
	ref, h, err := p.cat.OpenNamed(ctx, "n1")
	if err != nil {
		t.Fatal(err)
	}
	g, _ := h.Birth()
	st, err := p.cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := layout.NewNamedReader(path.Join(p.env.chunkPath, layout.NamedObjectsDir), ref.ID, st.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	chunkBlocks := uint64(g.ChunkBytes) / 4096
	seen := map[string]bool{}
	walk := func(what string, root layout.RootName, current bool) {
		if root == layout.EmptyRoot {
			return
		}
		img, err := reader.Open(ctx, root)
		if err != nil {
			t.Fatalf("a cold open of %s: %v", what, err)
		}
		seen["root "+fmt.Sprint(root)] = true
		for sh, name := range img.Root().Segments { // each segment OBJECT the root names, by its name
			if _, _, err := img.Segment(ctx, sh); err != nil {
				t.Fatalf("%s: segment of shard %d: %v", what, sh, err)
			}
			seen["segment "+fmt.Sprint(name)] = true
		}
		for c := uint64(0); c < uint64(g.SizeBytes)/uint64(g.ChunkBytes); c++ {
			r, zero, err := img.Resolve(ctx, c)
			if err != nil {
				t.Fatalf("%s: chunk %d: %v", what, c, err)
			}
			if zero {
				continue
			}
			seen["chunk "+r.Chunk.Path()] = true
			if current && c == lba/chunkBlocks {
				chunk, err := reader.ReadRef(ctx, r)
				if err != nil {
					t.Fatalf("a cold read of chunk %d: %v", c, err)
				}
				off := (lba % chunkBlocks) * 4096
				block = chunk[off : off+4096]
			}
		}
	}
	if h.Current != nil {
		walk("the record's current image", *h.Current, true)
	}
	for name, snap := range h.Snapshots {
		walk("the snapshot "+name, snap.Root, false)
	}
	return len(seen), len(h.Snapshots), block
}

// THE CHECK, by the real binaries with no master: ONE
// NAMED VOLUME, STOPPED POLITELY AND STARTED BY NAME EVERY 60 s, FOR LONGER
// THAN TWO MAINTENANCE INTERVALS (the interval is set to 180 s; eight
// sessions). Each session writes the same block again and cuts, so that its
// cut replaces objects.
//
// The volume of this harness is "n1": its phase over 180 s is 105 s, so on
// the code before the change NO SESSION OF 60 s REACHES ITS PASS (red there,
// at the first session); its phase over the 30 s spread is 15 s.
//
// JUDGED AT EVERY SESSION, in this order:
//
//  1. THE PROMISE, checked CONSERVATIVELY: the first pass's own log line
//     (stamped by the process in UTC, to the microsecond, whatever the box's
//     time zone) is stamped no later than 30 s after a time taken
//     BEFORE THE PROCESS WAS LAUNCHED (the arm is after the launch, so this is
//     inside "due within 30 s of the loop's arm"; the elapsed time is
//     checked explicitly, not by a wait that would also accept a late pass);
//  2. it COMPLETED before the stop, without an error (an observation of this
//     run: a pass that did not complete fails the row, because the row would
//     then show nothing);
//  3. the polite stop exits without an error, and after it the block the
//     session wrote reads back from a cold reader;
//  4. from the second session on, LISTED MINUS REACHED at the session's end
//     (the objects under the volume's id, minus those the record's images
//     name, the current one and every snapshot's: each root, its segments,
//     its chunks, walked from the store) is
//     at most what one session replaces (a chunk, its segment and its
//     root). Listed, reached and the difference are printed for every
//     session.
//
// THE LINE WITH KILLS, MEASURE ONLY: four more sessions of 60 s, each ended by
// kill -9 with an acknowledged block that no cut has published (automatic
// cuts are switched off for these sessions, and the record's position is
// required unchanged at the kill: that is the line's premise, not its
// result). It asserts nothing about passes or objects; it prints, for each,
// whether a pass was logged, what it deleted, and listed, reached and the
// difference at the kill. At the end the last acknowledged block reads back.
func TestBlock12Named_ShortSessionsAreCleanedThroughTheProcess(t *testing.T) {
	const (
		session  = 60 * time.Second
		spread   = 30 * time.Second
		interval = "180s"
		polite   = 8
		killed   = 4
	)
	p := newNamedProc(t)
	a := p.own()
	clean := regexp.MustCompile(`maintenance volume=n1 clean=named record_gen=(\d+) deleted=(\d+) unclassified=(\d+) err=(.*)`)
	firstPass := func(log string) (line string, ok bool) {
		b, _ := os.ReadFile(log)
		for _, l := range strings.Split(string(b), "\n") {
			if clean.MatchString(l) {
				return l, true
			}
		}
		return "", false
	}
	block := func(s int) []byte { return bytes.Repeat([]byte{byte(s)}, 4096) }
	// stamp is the instant BY WHICH the line was logged. THE PROCESS STAMPS ITS LOG IN UTC, with microseconds (it
	// does not use the box's time zone): the stamp is read as UTC. A line with whole seconds only is taken at its
	// latest possible instant, the stamp plus one second.
	stamp := func(line string) time.Time {
		t.Helper()
		if len(line) >= 26 {
			if at, err := time.ParseInLocation("2006/01/02 15:04:05.000000", line[:26], time.UTC); err == nil {
				return at
			}
		}
		at, err := time.ParseInLocation("2006/01/02 15:04:05", line[:19], time.UTC)
		if err != nil {
			t.Fatalf("the log line carries no time: %q", line)
		}
		return at.Add(time.Second)
	}
	for s := 1; s <= polite; s++ {
		launched := time.Now() // BEFORE the process exists: the loop's arm is later
		vol := p.h.start(t, fmt.Sprintf("named-session-%d", s), p.h.volume, p.args("s1", p.base, a, "--chunk-maintenance-interval", interval)...)
		c := p.serve(t, vol, a.nvme)
		served := time.Now()
		c.write(t, 7, block(s))
		c.flush(t)
		token := startIncarnation(t, vol)
		if out, errOut, code := p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", a.status, "--at", token, "--timeout", "60s"); code != 0 {
			t.Fatalf("session %d: the cut: exit %d: %s %s", s, code, out, errOut)
		}
		var line string
		poll(t, session-time.Since(served), fmt.Sprintf("session %d: no pass was logged in the session at all", s), func() bool {
			var ok bool
			line, ok = firstPass(vol.log)
			return ok
		})
		// THE ELAPSED TIME, EXPLICITLY: the instant by which the pass's line was logged (its own stamp, in UTC, to the
		// microsecond), counted from the time taken before the launch, must be inside the spread. Nothing is
		// rounded in the pass's favour.
		at := stamp(line).Sub(launched)
		if at <= 0 {
			t.Fatalf("session %d: the first pass is stamped before the launch (%s): the line is not this session's: %s", s, at, line)
		}
		if at > spread {
			t.Fatalf("session %d: the first pass was logged %s after the time taken before the launch; the promise is due within %s of the loop's arm, which is later than the launch: %s", s, at, spread, line)
		}
		m := clean.FindStringSubmatch(line)
		if m[4] != "<nil>" {
			t.Fatalf("session %d: the first pass did not complete: %s", s, line)
		}
		poll(t, 2*session, "the session's 60 s did not pass", func() bool { return time.Since(served) >= session })
		c.close()
		vol.term(t, 60*time.Second)
		if vol.err != nil {
			t.Fatalf("session %d: the polite stop exited with %v", s, vol.err)
		}
		listed := p.objects(t)
		reached, snaps, cold := p.reachedAndBlock(t, 7)
		if !bytes.Equal(cold, block(s)) {
			t.Fatalf("session %d: after the polite stop the block the session wrote does not read back from a cold reader", s)
		}
		t.Logf("NAMED-PASS-SCHEDULE: session %d of %d (polite): the first pass logged at most %.1f s after the time taken before the launch, on the record at generation %s, deleted=%s; at the session's end the record names %d snapshots, listed=%d reached=%d difference=%d", s, polite, at.Seconds(), m[1], m[2], snaps, listed, reached, listed-reached)
		if s >= 2 && listed-reached > 3 {
			t.Fatalf("session %d: listed minus reached is %d at the session's end; one session replaces a chunk, its segment and its root (3)", s, listed-reached)
		}
	}
	p.noMaster(t)

	// THE LINE WITH KILLS: measure only.
	for s := 1; s <= killed; s++ {
		vol := p.h.start(t, fmt.Sprintf("named-killed-%d", s), p.h.volume, p.args("s1", p.base, a, "--chunk-maintenance-interval", interval, "--chunk-capture-interval", "0")...)
		c := p.serve(t, vol, a.nvme)
		served := time.Now()
		before := p.record(t).Position
		c.write(t, 7, block(100+s))
		c.flush(t) // acknowledged; no cut of this session publishes it
		poll(t, 2*session, "the session's 60 s did not pass", func() bool { return time.Since(served) >= session })
		line, ok := firstPass(vol.log)
		c.close()
		listed := p.objects(t)
		reached, _, _ := p.reachedAndBlock(t, 7)
		if at := p.record(t).Position; at != before {
			t.Fatalf("killed session %d: the record's position moved from %d to %d before the kill: a cut published in this session, so the kill does not fall before any cut", s, before, at)
		}
		vol.kill(t)
		t.Logf("NAMED-PASS-SCHEDULE-KILL: session %d of %d ended by kill -9 at 60 s, after an acknowledged write and before any cut of the session: a pass was logged in it: %t (%s); at the kill listed=%d reached=%d difference=%d (measure only)", s, killed, ok, strings.TrimSpace(line), listed, reached, listed-reached)
	}
	last := p.h.start(t, "named-after-the-kills", p.h.volume, p.args("s1", p.base, a, "--chunk-maintenance-interval", interval, "--chunk-capture-interval", "0")...)
	c := p.serve(t, last, a.nvme)
	if got := c.read(t, 7, 4096); !bytes.Equal(got, block(100+killed)) {
		t.Fatal("after the killed sessions the last acknowledged block does not read back")
	}
	c.close()
	last.term(t, 60*time.Second)
	if last.err != nil {
		t.Fatalf("the last polite stop exited with %v", last.err)
	}
	t.Logf("NAMED-PASS-SCHEDULE-KILL: after the last kill the volume started by name, the last acknowledged block read back; the store holds %d objects after its polite stop", p.objects(t))
}
