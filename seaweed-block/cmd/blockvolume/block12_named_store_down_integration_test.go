//go:build subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"errors"
	"path"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// THE STORE AWAY IN THE MIDDLE OF A CHECKPOINT, ON A NAMED VOLUME, with the
// real binaries and no master. The timer is off. An image is written and
// flushed; a checkpoint starts and the store's reply to its first chunk
// object is HELD; the volume server is stopped while it is held, then the
// reply is released. For a minute the guest writes and flushes, each command
// answering within storeDownBound and none failing. The checkpoint answers
// with a typed failure (its no-progress window, 30 s, ends inside the
// outage). The volume server comes back; the NEXT checkpoint commits; a cold
// read of that image, from the store alone, holds every flushed block; the
// record still holds that image after the read (nothing else captured), and
// a polite stop exits 0.
func TestBlock12Named_StoreAwayInACheckpointAndBack(t *testing.T) {
	if testListenHost() != "127.0.0.1" {
		t.Fatal("the causal filer front requires loopback")
	}
	var boundary *snapshotFilerBoundary
	cluster := startWorkspaceWeedWith(t, t.TempDir(), w4WeedOpts{VolumeSizeLimitMB: 256, VolumeMax: 32,
		FilerBind: "127.0.0.2", FilerFront: func(c *w4WeedCluster) { boundary = newSnapshotFilerBoundary(t, c) }})
	p := newNamedProcOn(t, cluster)
	boundary.id, boundary.dir = p.id, path.Join(p.env.chunkPath, layout.NamedObjectsDir, p.id.String())
	a := p.own()
	vol := p.h.start(t, "named-store-down", p.h.volume, p.args("s1", p.base, a, "--chunk-capture-interval", "0", "--chunk-snapshot-schedule", "off")...)
	c := p.serve(t, vol, a.nvme)
	at := startIncarnation(t, vol)
	const stallWindow = 30 * time.Second
	cut := []string{"ops", "chunk", "cut", "--volume", "n1", "--status-addr", a.status, "--at", at}
	guestWriteAndCut(t, p, vol, c, a.status, 1023)
	committed := firstCommitted(t, p)

	// The image: 48 chunks, 64 blocks each, flushed.
	want := map[uint64][]byte{1023: bytes.Repeat([]byte("first-guest-wr!!"), 4096/16)}
	for ch := 0; ch < cutCrashChunks; ch++ {
		for i := 0; i < cutCrashPer; i++ {
			lba := uint64(ch*ladderChunkBlocks + i)
			want[lba] = cutCrashBlock('B', lba)
			c.write(t, lba, want[lba])
		}
	}
	c.flush(t)

	// The checkpoint starts; its first chunk object's reply is held.
	reached := boundary.arm("OBJECT", "")
	type answer struct {
		rc   int
		out  string
		at   time.Duration
		when time.Time
	}
	answered := make(chan answer, 1)
	cutStart := time.Now()
	cutCtx, cutCancel := context.WithTimeout(context.Background(), 5*time.Minute)
	cutDone := make(chan struct{})
	go func() {
		defer close(cutDone)
		out, errOut, rc, err := runCLI(cutCtx, p.env.h, append(append([]string{}, cut...), "--timeout", stallWindow.String())...)
		if err != nil {
			rc, errOut = -1, errOut+err.Error()
		}
		answered <- answer{rc, out + errOut, time.Since(cutStart), time.Now()}
	}()
	t.Cleanup(func() { boundary.unblock(); cutCancel(); <-cutDone })
	select {
	case <-reached:
	case <-time.After(30 * time.Second):
		t.Fatal("inconclusive: the checkpoint wrote no chunk object within 30s, so the store would not go away inside it")
	}
	if rec := p.record(t); rec.Current == nil || *rec.Current != *committed.Current {
		t.Fatalf("the checkpoint committed while its first chunk object was unanswered: %+v", rec.Current)
	}
	p.env.cluster.stopProc(t, "volume")
	if held, why := boundary.stillHeld(); !held {
		t.Fatalf("inconclusive: the held chunk object was not waiting when the store went away (%s)", why)
	}
	boundary.unblock()
	downAt := time.Now()

	// A minute of guest writes and flushes with the store away.
	var slowest time.Duration
	op := func(f func() error) error {
		start := time.Now()
		_ = c.io.SetDeadline(start.Add(storeDownBound))
		err := f()
		if d := time.Since(start); d > slowest {
			slowest = d
		}
		var ne interface{ Timeout() bool }
		if errors.As(err, &ne) && ne.Timeout() {
			t.Fatalf("store away: a guest command did not answer within %s: %v", storeDownBound, err)
		}
		return err
	}
	var got *answer
	written, errs := 0, 0
	var pending []uint64
	pendingBytes := map[uint64][]byte{}
	for n := 0; time.Since(downAt) < time.Minute; n++ {
		ch, i := (n/cutCrashPer)%cutCrashChunks, n%cutCrashPer
		lba := uint64(ch*ladderChunkBlocks + i)
		b := cutCrashBlock(byte('C'+n/(cutCrashChunks*cutCrashPer)), lba)
		if err := op(func() error { return c.tryWrite(lba, b) }); err != nil {
			errs++
			continue
		}
		written++
		pending = append(pending, lba)
		pendingBytes[lba] = b
		if len(pending) == 8 || time.Since(downAt) >= time.Minute-time.Second {
			if err := op(c.tryFlush); err != nil {
				errs++
			} else {
				for _, l := range pending {
					want[l] = pendingBytes[l]
				}
			}
			pending = pending[:0]
			clear(pendingBytes)
		}
		if got == nil {
			select {
			case x := <-answered:
				got = &x
			default:
			}
		}
		ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Millisecond)
		<-ctx.Done()
		cancel()
	}
	if len(pending) > 0 {
		if err := op(c.tryFlush); err != nil {
			errs++
		} else {
			for _, l := range pending {
				want[l] = pendingBytes[l]
			}
		}
	}
	if written == 0 || errs != 0 || slowest >= storeDownBound {
		t.Fatalf("store away: the guest was disturbed: %d writes, %d errors, slowest answer %s", written, errs, slowest)
	}
	// The checkpoint's answer is due inside the outage: its window, the CLI's
	// 5 s observation slack and a margin after the store went away.
	due := downAt.Add(stallWindow + 5*time.Second + 30*time.Second)
	if got == nil {
		select {
		case x := <-answered:
			got = &x
		case <-time.After(time.Until(due)):
			t.Fatalf("store away: the checkpoint had not answered %s after the store went away (its window %s)", time.Since(downAt).Round(time.Second), stallWindow)
		}
	}
	if got.when.After(due) {
		t.Fatalf("store away: the checkpoint answered %s after the store went away, past its bound %s", got.when.Sub(downAt).Round(time.Millisecond), due.Sub(downAt))
	}
	if code, ok := stalledCutFailure(got.rc, got.out); !ok {
		t.Fatalf("store away: the checkpoint answered exit %d code %q: %s; want exit 1 cut_stalled", got.rc, code, firstLine(got.out))
	}
	t.Logf("store away: guest writes %d, errors 0, slowest answer %s; the checkpoint answered cut_stalled %s after it began",
		written, slowest.Round(time.Millisecond), got.at.Round(time.Millisecond))

	// The store comes back; the NEXT checkpoint commits.
	p.env.cluster.restartProc(t, "volume")
	backAt := time.Now()
	p.storeBack(t)
	if rec := p.record(t); rec.Current == nil || *rec.Current != *committed.Current {
		t.Fatalf("store back: the record's image moved across the outage (%v -> %v): the checkpoint the outage hit committed", committed.Current, rec.Current)
	}
	var next layout.Head
	poll(t, 2*time.Minute, "no checkpoint committed after the store came back", func() bool {
		_, _, rc := p.env.h.run(t, append(append([]string{}, cut...), "--timeout", "60s")...)
		next = p.record(t)
		moved := next.Current != nil && *next.Current != *committed.Current
		if moved && rc != 0 {
			t.Fatalf("store back: inconclusive: the record's image moved on a checkpoint that answered exit %d", rc)
		}
		return moved
	})
	t.Logf("store back: a checkpoint committed %s after the restart (record generation %d -> %d)", time.Since(backAt).Round(time.Millisecond), committed.Gen, next.Gen)

	// A cold read of that image holds every flushed block.
	ctx := context.Background()
	ref, _, err := p.cat.OpenNamed(ctx, "n1")
	if err != nil {
		t.Fatal(err)
	}
	st, err := p.cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := layout.NewNamedReader(path.Join(p.env.chunkPath, layout.NamedObjectsDir), p.id, st.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	img, err := reader.Open(ctx, *next.Current)
	if err != nil {
		t.Fatalf("a cold open of the committed image: %v", err)
	}
	chunks := map[uint64][]byte{}
	for lba, w := range want {
		idx := lba / ladderChunkBlocks
		data, ok := chunks[idx]
		if !ok {
			r, zero, err := img.Resolve(ctx, idx)
			if err != nil || zero {
				t.Fatalf("the committed image has no chunk %d (zero %t): %v", idx, zero, err)
			}
			if data, err = reader.ReadRef(ctx, r); err != nil {
				t.Fatalf("a cold read of chunk %d: %v", idx, err)
			}
			chunks[idx] = data
		}
		off := (lba % ladderChunkBlocks) * 4096
		if uint64(len(data)) < off+4096 || !bytes.Equal(data[off:off+4096], w) {
			t.Fatalf("store back: block %d of the committed image, read cold, is not the last flushed write", lba)
		}
	}
	if now := p.record(t); now.Current == nil || *now.Current != *next.Current {
		t.Fatalf("store back: the record's image moved during the cold read (%v -> %v)", next.Current, now.Current)
	}
	c.close()
	vol.term(t, 60*time.Second)
	if vol.err != nil {
		t.Fatalf("the polite stop ended with %v; want exit 0; its log ends:\n%s", vol.err, vol.tail(30))
	}
	p.noMaster(t)
	t.Logf("NAMED STORE AWAY: %d blocks read cold from %d chunks of the committed image, each the last flushed write; polite stop exit 0", len(want), len(chunks))
}
