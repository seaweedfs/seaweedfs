//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// namedChunkStats is the part of /status/durable these rows read: the named
// volume's cut counters and UnprotectedSince.
type namedChunkStats struct {
	CutsOK               uint64
	CutsFailed           uint64
	CutsAborted          map[string]uint64
	CutsStarted          map[string]uint64
	UnprotectedSinceNs   int64
	LastCutNs            int64
	UploadedBytesTotal   uint64
	AbortedUploadedBytes uint64
}

// cutAttempt is one cut attempt as the process logged it.
type cutAttempt struct {
	at       time.Time
	uploaded int
	err      string
}

var cutPhasesLine = regexp.MustCompile(`^(\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}\.\d{6}) .*storage: cut phases .* uploaded=(\d+) .* err=(".*")$`)

// cutAttempts reads every cut attempt the process logged at or after from.
func cutAttempts(t *testing.T, logPath string, from time.Time) []cutAttempt {
	t.Helper()
	raw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	var out []cutAttempt
	for _, line := range strings.Split(string(raw), "\n") {
		m := cutPhasesLine.FindStringSubmatch(strings.TrimSpace(line))
		if m == nil {
			continue
		}
		at, err := time.ParseInLocation("2006/01/02 15:04:05.000000", m[1], time.UTC) // the process stamps its log in UTC (internal/logging), whatever the box's time zone
		if err != nil || at.Before(from) {
			continue
		}
		up, _ := strconv.Atoi(m[2])
		e, _ := strconv.Unquote(m[3])
		out = append(out, cutAttempt{at: at, uploaded: up, err: e})
	}
	return out
}

func attemptsText(as []cutAttempt, since time.Time) string {
	var b strings.Builder
	for _, a := range as {
		e := a.err
		if len(e) > 90 {
			e = e[:90]
		}
		fmt.Fprintf(&b, "\n    +%6.1fs uploaded=%d err=%q", a.at.Sub(since).Seconds(), a.uploaded, e)
	}
	return b.String()
}

func readNamedChunkStats(t *testing.T, statusAddr string) namedChunkStats {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+statusAddr+"/status/durable?volume=n1", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /status/durable: %v", err)
	}
	defer resp.Body.Close()
	var body struct {
		Volumes []struct {
			Chunk struct {
				Stats namedChunkStats
			}
		}
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || len(body.Volumes) != 1 {
		t.Fatalf("decode /status/durable: %v (%d volumes)", err, len(body.Volumes))
	}
	return body.Volumes[0].Chunk.Stats
}

// latencies is one phase's measured write+flush times.
type latencies []time.Duration

func (l latencies) String() string {
	if len(l) == 0 {
		return "no samples"
	}
	s := append(latencies(nil), l...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	q := func(f float64) time.Duration { return s[int(f*float64(len(s)-1))] }
	return fmt.Sprintf("n=%d p50=%s p90=%s p99=%s max=%s", len(s), q(0.50), q(0.90), q(0.99), s[len(s)-1])
}

// guestPhase writes 4 KiB blocks (each write then a flush) for d, one every
// pace, and returns the acknowledged blocks and the measured latencies; a
// write or flush not acknowledged fails the row.
func guestPhase(t *testing.T, c *nvmeInitiator, tag string, first uint64, d, pace time.Duration, acked map[uint64][]byte) latencies {
	t.Helper()
	var lat latencies
	began := time.Now()
	for i := 0; time.Since(began) < d; i++ {
		lba := first + uint64(i%512)
		b := bytes.Repeat([]byte(fmt.Sprintf("%s-%07d|", tag, i)), 4096/16)[:4096]
		w := time.Now()
		if err := c.tryWrite(lba, b); err != nil {
			t.Fatalf("%s: write %d (%s into the phase) was not acknowledged: %v", tag, i, time.Since(began).Round(time.Second), err)
		}
		if err := c.tryFlush(); err != nil {
			t.Fatalf("%s: flush %d (%s into the phase) was not acknowledged: %v", tag, i, time.Since(began).Round(time.Second), err)
		}
		lat = append(lat, time.Since(w))
		acked[lba] = b
		ctx, cancel := waits.Deadline(t, context.Background(), pace)
		<-ctx.Done()
		cancel()
	}
	return lat
}

// currentCut reports whether the status shows a cut in flight.
func currentCut(t *testing.T, statusAddr string) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+statusAddr+"/status/durable?volume=n1", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /status/durable: %v", err)
	}
	defer resp.Body.Close()
	var body struct {
		Volumes []struct {
			Chunk struct {
				CurrentCut json.RawMessage
			}
		}
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || len(body.Volumes) != 1 {
		t.Fatalf("decode /status/durable: %v", err)
	}
	cc := string(body.Volumes[0].Chunk.CurrentCut)
	return cc != "" && cc != "null"
}

func abortsTotal(s namedChunkStats) (n uint64) {
	for _, v := range s.CutsAborted {
		n += v
	}
	return n
}

// namedP24TriggerBytes is the distance trigger the two control rows use to
// start a cut at a moment they choose (the default row has none).
const (
	namedP24TriggerBytes  = 4 << 20
	namedP24TriggerBlocks = 2 * namedP24TriggerBytes / 4096
)

// guestWriteAndCut makes one guest write and one explicit cut: a named
// volume's quiet opening writes no record before a guest write, so a row
// that needs a committed cut makes the first itself.
func guestWriteAndCut(t *testing.T, p *namedProc, vol *daemon, c *nvmeInitiator, status string, lba uint64) {
	t.Helper()
	c.write(t, lba, bytes.Repeat([]byte("first-guest-wr!!"), 4096/16))
	c.flush(t)
	if out, errOut, code := p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", status, "--at", startIncarnation(t, vol), "--timeout", "60s"); code != 0 {
		t.Fatalf("the explicit first cut: exit %d: %s %s", code, out, errOut)
	}
}

// firstCommitted waits for the named volume's first committed cut.
func firstCommitted(t *testing.T, p *namedProc) layout.Head {
	t.Helper()
	var h layout.Head
	poll(t, 90*time.Second, "the named volume's first committed cut never appeared in the record", func() bool {
		h = p.record(t)
		return h.Current != nil && *h.Current != layout.EmptyRoot
	})
	return h
}

// A STORE OUTAGE LONGER THAN THE CUT TIMER, in the configuration an agent volume gets
// by default: the cut timer at 5 minutes ALONE (no distance trigger, the
// default schedule). A LIVE named process (never relaunched) serves; the
// store's filer is stopped for LONGER THAN THE TIMER while the guest writes
// every second. Printed: the write+flush latency distribution during the
// outage beside the store-up baseline; every cut attempt the process logged
// in the outage (its time, the bytes it uploaded, its error) and what started
// them (CutsStarted); the bytes sent to the store by the failed attempts
// (UploadedBytesTotal); UnprotectedSince held at the last committed cut's
// barrier. The store returns: the seconds to the first committed cut with no
// command; the same process id; every acknowledged write reads back.
func TestBlock12Named_P24_StoreAwayPastTheTimer(t *testing.T) {
	const interval, margin = 5 * time.Minute, 90 * time.Second
	const away = interval + 75*time.Second
	p := newNamedProc(t)
	a := p.own()
	vol := p.h.start(t, "named-p24", p.h.volume, p.args("s1", p.base, a, "--chunk-capture-interval", "5m")...)
	pid := vol.proc.Pid
	c := p.serve(t, vol, a.nvme)
	guestWriteAndCut(t, p, vol, c, a.status, 1)
	committed := firstCommitted(t, p)
	acked := map[uint64][]byte{}
	base := guestPhase(t, c, "p24-base", 64, 20*time.Second, 100*time.Millisecond, acked)
	committed = p.record(t)
	before := readNamedChunkStats(t, a.status)
	if before.UnprotectedSinceNs == 0 {
		t.Fatalf("the status shows no UnprotectedSince after a committed cut: %+v", before)
	}

	p.env.cluster.stopProc(t, "filer")
	stopped := time.Now()
	outage := guestPhase(t, c, "p24-away", 2048, away, time.Second, acked)
	during := readNamedChunkStats(t, a.status)
	attempts := cutAttempts(t, vol.log, stopped)
	t.Logf("P24 LATENCY baseline (the store up): %s", base)
	t.Logf("P24 LATENCY the store away %s (> the timer %s): %s", away, interval, outage)
	t.Logf("P24 CUT ATTEMPTS in the outage: %d; started by %v -> %v; ok %d -> %d, failed %d -> %d, aborted %v -> %v; bytes uploaded by every attempt %d -> %d (aborted cuts %d -> %d):%s",
		len(attempts), before.CutsStarted, during.CutsStarted, before.CutsOK, during.CutsOK, before.CutsFailed, during.CutsFailed,
		before.CutsAborted, during.CutsAborted, before.UploadedBytesTotal, during.UploadedBytesTotal,
		before.AbortedUploadedBytes, during.AbortedUploadedBytes, attemptsText(attempts, stopped))
	t.Logf("P24 UnprotectedSince %s while away (before the store left: %s)",
		time.Unix(0, during.UnprotectedSinceNs).UTC().Format(time.RFC3339Nano), time.Unix(0, before.UnprotectedSinceNs).UTC().Format(time.RFC3339Nano))
	if during.CutsOK != before.CutsOK {
		t.Errorf("a cut committed while the store was away (ok %d -> %d)", before.CutsOK, during.CutsOK)
	}
	if during.UnprotectedSinceNs != before.UnprotectedSinceNs {
		t.Errorf("UnprotectedSince moved while no cut could commit: %d -> %d", before.UnprotectedSinceNs, during.UnprotectedSinceNs)
	}
	if during.UploadedBytesTotal != before.UploadedBytesTotal {
		t.Errorf("the failed attempts uploaded %d bytes while the store was away; want 0", during.UploadedBytesTotal-before.UploadedBytesTotal)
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
		cut = p.record(t)
		return cut.Current != nil && *cut.Current != *committed.Current && cut.Position > committed.Position
	})
	after := time.Since(returned)
	end := readNamedChunkStats(t, a.status)
	if vol.proc.Pid != pid {
		t.Fatalf("the process id changed: %d -> %d", pid, vol.proc.Pid)
	}
	for lba, b := range acked {
		got, err := c.tryRead(lba, len(b))
		if err != nil || !bytes.Equal(got, b) {
			t.Fatalf("acknowledged lba %d does not read back after the store's return (err %v)", lba, err)
		}
	}
	c.close()
	back := cutAttempts(t, vol.log, returned)
	t.Logf("P24 THE NUMBER (the timer alone): the store away %s; write+flush during it %s (baseline %s); the store back at t0: the first committed cut with NO command at t0 + %.1f s (position %d -> %d, generation %d -> %d), started by %v; attempts after t0:%s; UnprotectedSince now %s; the same process (pid %d) throughout",
		away, outage, base, after.Seconds(), committed.Position, cut.Position, committed.Gen, cut.Gen, end.CutsStarted, attemptsText(back, returned),
		time.Unix(0, end.UnprotectedSinceNs).UTC().Format(time.RFC3339Nano), pid)
	p.noMaster(t)
}

// THE HELD-CUT CONTROL: the same writes while a cut is HELD in flight (the
// filer frozen by SIGSTOP after the distance trigger started a cut): the
// latency distribution beside the store-up baseline shows whether a write
// waits on a cut.
func TestBlock12Named_P24_HeldCutControl(t *testing.T) {
	p := newNamedProc(t)
	a := p.own()
	vol := p.h.start(t, "named-p24-held", p.h.volume, p.args("s1", p.base, a, "--chunk-capture-interval", "5m", "--chunk-cut-distance-bytes", strconv.Itoa(namedP24TriggerBytes))...)
	c := p.serve(t, vol, a.nvme)
	guestWriteAndCut(t, p, vol, c, a.status, 1)
	firstCommitted(t, p)
	acked := map[uint64][]byte{}
	base := guestPhase(t, c, "p24-base", 64, 20*time.Second, 100*time.Millisecond, acked)
	filer := p.env.cluster.procs["filer"].cmd.Process
	if err := filer.Signal(syscall.SIGSTOP); err != nil {
		t.Fatalf("freeze the filer: %v", err)
	}
	_ = guestWrites(c, 8192, namedP24TriggerBlocks, "p24-trigger")
	poll(t, 30*time.Second, "no cut in flight while the filer is frozen", func() bool { return currentCut(t, a.status) })
	held := guestPhase(t, c, "p24-held", 1024, 30*time.Second, 100*time.Millisecond, acked)
	stillHeld := currentCut(t, a.status)
	if err := filer.Signal(syscall.SIGCONT); err != nil {
		t.Fatalf("thaw the filer: %v", err)
	}
	poll(t, 2*time.Minute, "the held cut never ended after the filer thawed", func() bool { return !currentCut(t, a.status) })
	c.close()
	t.Logf("P24 HELD-CUT CONTROL: write+flush with the store up %s; with a cut HELD in flight (the filer frozen 30 s; still in flight at the end: %t) %s", base, stillHeld, held)
}

// THE FAILED-UPLOAD ROW (the abort pair's back-off question): the store
// answers and then FAILS MID-UPLOAD. The distance trigger is set high (128
// MiB) so ONE cut has much to upload; the guest writes 200 MiB of new blocks
// in the background; the moment that cut is in flight and has uploaded some
// but not all of it, the volume server is killed. The attempts retry while it
// is away (90 s); it returns and a cut commits. Printed: every attempt's time,
// the chunks it uploaded and its error; the bytes uploaded at the kill, while
// away, and by the committing attempt (what each failed attempt re-sends).
func TestBlock12Named_P24_FailedUploadResends(t *testing.T) {
	// HELD, not credited: its oracle cannot tell an interrupted upload (the
	// upload total advances only when an attempt exits). It is rebuilt to gate
	// the next upload payload at the test's store front, after the
	// retry rule for an attempt that already sent bytes.
	if os.Getenv("SWBLOCK_P24_UPLOAD_ROW") != "1" {
		t.Skip("P24's failed-upload row is held (its oracle is being rebuilt); SWBLOCK_P24_UPLOAD_ROW=1 runs the old form")
	}
	const trigger = 128 << 20
	p := newNamedProc(t)
	a := p.own()
	vol := p.h.start(t, "named-p24-upload", p.h.volume, p.args("s1", p.base, a, "--chunk-capture-interval", "5m", "--chunk-cut-distance-bytes", strconv.Itoa(trigger))...)
	c := p.serve(t, vol, a.nvme)
	committed := firstCommitted(t, p)
	before := readNamedChunkStats(t, a.status)
	started := time.Now()
	type written struct{ acked map[uint64][]byte }
	done := make(chan written, 1)
	go func() { done <- written{guestWrites(c, 0, 200<<20/4096, "p24-upload")} }()
	var atKill namedChunkStats
	deadline := time.Now().Add(3 * time.Minute)
	for {
		if time.Now().After(deadline) {
			t.Fatal("the 128 MiB cut never was in flight with part of its upload done")
		}
		st := readNamedChunkStats(t, a.status)
		if st.UploadedBytesTotal > before.UploadedBytesTotal && currentCut(t, a.status) {
			atKill = st
			break
		}
		ctx, cancel := waits.Deadline(t, context.Background(), 50*time.Millisecond)
		<-ctx.Done()
		cancel()
	}
	p.env.cluster.stopProc(t, "volume")
	killed := time.Now()
	w := <-done
	ctx, cancel := waits.Deadline(t, context.Background(), 90*time.Second)
	<-ctx.Done()
	cancel()
	mid := readNamedChunkStats(t, a.status)
	p.env.cluster.restartProc(t, "volume")
	returned := time.Now()
	var cut layout.Head
	poll(t, 5*time.Minute, "no committed cut after the volume server returned", func() bool {
		cut = p.record(t)
		return cut.Current != nil && *cut.Current != *committed.Current && cut.Position > committed.Position
	})
	committedAt := time.Since(returned)
	end := readNamedChunkStats(t, a.status)
	for lba, b := range w.acked {
		got, err := c.tryRead(lba, len(b))
		if err != nil || !bytes.Equal(got, b) {
			t.Fatalf("acknowledged lba %d does not read back (err %v)", lba, err)
		}
	}
	c.close()
	t.Logf("P24 FAILED-UPLOAD ROW: %d blocks acknowledged; the volume server killed %.1f s after the writes began with a cut in flight and %d bytes of it uploaded; away 90 s; back at t0, a committed cut at t0 + %.1f s. UPLOADED BYTES: %d before, %d at the kill, %d at the end of the outage (the failed attempts sent %d), %d at the end (the committing attempts sent %d); aborted cuts' bytes %d -> %d; started by %v; failed %d -> %d; attempts from the first write:%s",
		len(w.acked), killed.Sub(started).Seconds(), atKill.UploadedBytesTotal-before.UploadedBytesTotal, committedAt.Seconds(),
		before.UploadedBytesTotal, atKill.UploadedBytesTotal, mid.UploadedBytesTotal, mid.UploadedBytesTotal-atKill.UploadedBytesTotal,
		end.UploadedBytesTotal, end.UploadedBytesTotal-mid.UploadedBytesTotal, before.AbortedUploadedBytes, end.AbortedUploadedBytes,
		end.CutsStarted, before.CutsFailed, end.CutsFailed, attemptsText(cutAttempts(t, vol.log, started), started))
}
