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
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// headWrite is one ACKNOWLEDGED record write of one volume, as the holder
// logs it (level=INFO): the generation it moved from and to, its cause, the
// session it names and the record's activity after it.
type headWrite struct {
	from, to      uint64
	kind, session string
	activity      string
}

func (w headWrite) String() string {
	return fmt.Sprintf("%d->%d %s %q %s", w.from, w.to, w.kind, w.session, w.activity)
}

var (
	headWriteInfo    = regexp.MustCompile(`layout: HEAD write level=INFO volume="[^"]*" volume_id=([0-9a-f]+) gen=(\d+)->(\d+) head_write=([a-z-]+) session="([^"]*)" .*? activity=([a-z]+) `)
	headWriteUnknown = regexp.MustCompile(`layout: HEAD write level=WARN outcome=unknown volume="[^"]*" volume_id=([0-9a-f]+) expected_gen=(\d+) head_write=([a-z-]+)`)
)

// headWrites is the acknowledged record writes of the volume id, in the
// holder log's order, and the writes of that volume whose outcome the holder
// logged as unknown (an error or a lost answer: never proof of a write).
func headWrites(t *testing.T, logPath, volumeID string) (acked []headWrite, unknown []string) {
	t.Helper()
	raw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range headWriteInfo.FindAllStringSubmatch(string(raw), -1) {
		if m[1] != volumeID {
			continue
		}
		from, _ := strconv.ParseUint(m[2], 10, 64)
		to, _ := strconv.ParseUint(m[3], 10, 64)
		acked = append(acked, headWrite{from: from, to: to, kind: m[4], session: m[5], activity: m[6]})
	}
	for _, m := range headWriteUnknown.FindAllStringSubmatch(string(raw), -1) {
		if m[1] == volumeID {
			unknown = append(unknown, m[0])
		}
	}
	return acked, unknown
}

// sessionChain requires that the acknowledged writes from generation from to
// generation to are EXACTLY the pairs given, gen by gen with no gap: each pair
// a session-begin (activity snap) and the end named for it, both naming the
// same session, the end leaving the record idle. A missing write, an unknown
// outcome, a retry begin, or an end naming another session fails.
func sessionChain(t *testing.T, writes []headWrite, unknown []string, from, to uint64, ends ...string) []string {
	t.Helper()
	if len(unknown) > 0 {
		t.Fatalf("record writes of the volume with an unknown outcome: %v; want none", unknown)
	}
	var chain []headWrite
	for _, w := range writes {
		if w.from >= from && w.to <= to {
			chain = append(chain, w)
		}
	}
	if len(chain) != 2*len(ends) {
		t.Fatalf("record writes from generation %d to %d: %v; want exactly %d begin/end pairs %v", from, to, chain, len(ends), ends)
	}
	sessions := make([]string, 0, len(ends))
	at := from
	for i, end := range ends {
		begin, last := chain[2*i], chain[2*i+1]
		for _, w := range []headWrite{begin, last} {
			if w.from != at || w.to != at+1 {
				t.Fatalf("record write %v: want generation %d->%d (the chain %v)", w, at, at+1, chain)
			}
			at++
		}
		if begin.kind != "session-begin" || begin.session == "" || begin.activity != "snap" {
			t.Fatalf("pair %d begins with %v; want a session-begin with activity snap (the chain %v)", i+1, begin, chain)
		}
		if last.kind != end || last.session != begin.session || last.activity != "idle" {
			t.Fatalf("pair %d ends with %v; want %s of %q leaving the record idle (the chain %v)", i+1, last, end, begin.session, chain)
		}
		sessions = append(sessions, begin.session)
	}
	if at != to {
		t.Fatalf("the chain ends at generation %d; want %d (%v)", at, to, chain)
	}
	return sessions
}

// cliCode is the typed code of the answer a failed ops chunk command printed.
func cliCode(t *testing.T, stdout string) string {
	t.Helper()
	var answer struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(stdout)), &answer); err != nil {
		t.Fatalf("the command's answer is not one JSON object: %v: %s", err, trimTo(stdout, 300))
	}
	return answer.Code
}

// storeSyncStatus reads /status/durable for n1: the named volume's storeSync
// policy and its last cut failure's code.
func storeSyncStatus(t *testing.T, statusAddr string) (policy, lastFailure string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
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
				StoreSync string `json:"storeSync"`
				Stats     struct {
					LastCutFailure *struct{ Code string }
				}
			}
		}
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || len(body.Volumes) != 1 {
		t.Fatalf("decode /status/durable: %v (%d volumes)", err, len(body.Volumes))
	}
	ch := body.Volumes[0].Chunk
	if ch.Stats.LastCutFailure != nil {
		lastFailure = ch.Stats.LastCutFailure.Code
	}
	return ch.StoreSync, lastFailure
}

// The store sync rule, as a process (the harness applies the sync rule over the
// whole store before the first write). A named volume's holder serves and
// commits; then a NARROWER rule turns the sync off for its chunk path:
//   - (a) the next cut is REFUSED (the CLI's typed code store_not_synced): no
//     commit, the record's image and position unchanged; status
//     fsync-required-REFUSED;
//   - (b) a DETACH answers the typed store_not_synced: the record stays LIVE
//     with the same image at the same checkpoint and the guest's I/O
//     continues;
//   - (c) the narrower rule removed: the next cut WITH DATA commits and the
//     status returns to fsync-required;
//   - one session at a time, in the holder's acknowledged record writes of this volume from the
//     committed generation to the restored one: exactly begin/rollback (the
//     refused cut), begin/stop-abort (the refused detach), begin/commit, gen
//     by gen, each end naming its begin's session and leaving the record
//     idle; no unknown outcome.
func TestBlock12Named_StoreSyncRefusedThenRestored(t *testing.T) {
	p := newNamedProc(t)
	a := p.own()
	vol := p.h.start(t, "store-sync", p.h.volume, p.args("s1", p.base, a)...)
	c := p.serve(t, vol, a.nvme)
	defer c.close()
	token := startIncarnation(t, vol)
	cut := func() (string, string, int) {
		t.Helper()
		return p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n1", "--status-addr", a.status, "--at", token, "--timeout", "30s")
	}
	block := func(s string) []byte { return bytes.Repeat([]byte(s), 4096/len(s)) }

	if policy, _ := storeSyncStatus(t, a.status); policy != "fsync-required" {
		t.Fatalf("at the start: storeSync %q; want the policy fsync-required", policy)
	}
	c.write(t, 1, block("synced-first-cut"))
	c.flush(t)
	if out, errOut, code := cut(); code != 0 {
		t.Fatalf("a cut under the store's sync rule: exit %d %s %s", code, trimTo(out, 300), trimTo(errOut, 300))
	}
	// The cut may first be answered cut_busy capture_held. A likely holder is
	// the first SCHEDULED snapshot, due at once on a volume with no scheduled
	// history (core/frontend/durable/chunk_snapshot_schedule.go,
	// snapshotScheduleFromHead): a capture session (s-3, snapshots 0->1) does
	// commit before this cut's own, but no busy answer has yet named its id, so
	// the cause stays a hypothesis. The helper waits a busy answer out; then
	// every capture session this process began must have ended.
	requireCaptureSessionsClosed(t, vol, 60*time.Second)
	committed := p.record(t)
	volumeID := committed.VolumeID.String()

	// (a) A narrower rule turns the sync off for the chunk path.
	if err := p.env.cluster.fsConfigure("-locationPrefix="+p.env.chunkPath, "-fsync=false"); err != nil {
		t.Fatal(err)
	}
	c.write(t, 2, block("refused-by-rule!"))
	c.flush(t)
	if out, errOut, code := cut(); code == 0 || cliCode(t, out) != "store_not_synced" {
		t.Fatalf("a cut under a rule that does not fsync: exit %d %s %s; want refused with the typed code store_not_synced", code, trimTo(out, 300), trimTo(errOut, 300))
	}
	refused := p.record(t)
	if refused.Position != committed.Position || refused.Current == nil || committed.Current == nil || *refused.Current != *committed.Current {
		t.Fatalf("the refused cut moved the record's image (position %d -> %d); want no commit", committed.Position, refused.Position)
	}
	if policy, last := storeSyncStatus(t, a.status); policy != "fsync-required-REFUSED" || last != "store_not_synced" {
		t.Fatalf("after the refused cut: storeSync %q, last failure %q; want REFUSED and store_not_synced", policy, last)
	}

	// (b) A detach under REFUSED.
	out, errOut, code := p.env.h.run(t, "ops", "chunk", "detach", "--volume", "n1", "--status-addr", a.status, "--at", token, "--timeout", "60s")
	if code == 0 || cliCode(t, out) != "store_not_synced" {
		t.Fatalf("a detach under a rule that does not fsync: exit %d %s %s; want the typed code store_not_synced", code, trimTo(out, 300), trimTo(errOut, 300))
	}
	if h := p.record(t); h.State != layout.StateLive || h.Position != committed.Position || h.Current == nil || *h.Current != *committed.Current {
		t.Fatalf("after the refused detach: state %q position %d image %v; want Live at the checkpoint %d with the image %v", h.State, h.Position, h.Current, committed.Position, committed.Current)
	}
	if got := c.read(t, 2, 4096); !bytes.Equal(got, block("refused-by-rule!")) {
		t.Fatal("after the refused detach the guest does not read its acknowledged block")
	}
	c.write(t, 3, block("guest-still-ok!!"))
	c.flush(t)

	// (c) The narrower rule removed: the next cut with data commits.
	if err := p.env.cluster.fsConfigure("-locationPrefix="+p.env.chunkPath, "-delete"); err != nil {
		t.Fatal(err)
	}
	if out, errOut, code := cut(); code != 0 {
		t.Fatalf("a cut once the rule syncs again: exit %d %s %s", code, trimTo(out, 300), trimTo(errOut, 300))
	}
	restored := p.record(t)
	if restored.Position <= committed.Position {
		t.Fatalf("the restored cut did not commit (position %d, was %d)", restored.Position, committed.Position)
	}
	if policy, _ := storeSyncStatus(t, a.status); policy != "fsync-required" {
		t.Fatalf("after a committed upload: storeSync %q; want fsync-required", policy)
	}
	// One session at a time, from the committed record to the restored one, in the holder's
	// acknowledged writes of THIS volume: the refused cut's session begins
	// and is rolled back before the detach's begins; the detach's session is
	// ended by its stop's abort before the restored cut's begins; that one
	// commits. No other write, no unknown outcome, no retry begin.
	writes, unknown := headWrites(t, vol.log, volumeID)
	sessions := sessionChain(t, writes, unknown, committed.Gen, restored.Gen, "session-rollback", "stop-abort", "commit")
	t.Logf("session chain gen %d..%d: sessions %v (cut rolled back, detach stop-aborted, restored cut committed)", committed.Gen, restored.Gen, sessions)
	p.noMaster(t)
	t.Logf("NAMED-STORE-SYNC: refused cut and detach under a rule that does not fsync (record Live at position %d, guest served); restored, the next cut committed", committed.Position)
}

// schedState is the named volume's scheduled-snapshot state from
// /status/durable. present is false when the status carries none.
type schedState struct {
	present     bool
	lastFailure string    // the last failure's code; "" if none
	failedAt    time.Time // when the last failure happened
	attempts    int       // failed attempts since the last success
	nextDue     time.Time // when the next attempt is due
	lastOK      time.Time // the last success; zero if none
}

// scheduledSnapshotStatus reads the named volume's scheduled-snapshot state.
func scheduledSnapshotStatus(t *testing.T, statusAddr string) schedState {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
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
				ScheduledSnapshot *struct {
					LastFailure *struct {
						Code string `json:"code"`
						AtNs int64  `json:"atNs"`
					} `json:"lastFailure"`
					Attempts  int   `json:"attempts"`
					NextDueNs int64 `json:"nextDueNs"`
					LastOkNs  int64 `json:"lastOkNs"`
				}
			}
		}
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || len(body.Volumes) != 1 {
		t.Fatalf("decode /status/durable: %v (%d volumes)", err, len(body.Volumes))
	}
	s := body.Volumes[0].Chunk.ScheduledSnapshot
	if s == nil {
		return schedState{}
	}
	st := schedState{present: true, attempts: s.Attempts, nextDue: time.Unix(0, s.NextDueNs)}
	if s.LastFailure != nil {
		st.lastFailure, st.failedAt = s.LastFailure.Code, time.Unix(0, s.LastFailure.AtNs)
	}
	if s.LastOkNs > 0 {
		st.lastOK = time.Unix(0, s.LastOkNs)
	}
	return st
}

// The store sync rule and a SCHEDULED attempt (no command): a named volume's
// process with the daily schedule on (its first take due at once, held by
// the quiet opening until a guest write). Under a NARROWER rule that does
// not fsync, the guest writes: the scheduled attempt is REFUSED (the
// schedule's last failure store_not_synced, status fsync-required-REFUSED),
// with no scheduled snapshot and the record's image and position unchanged.
// The rule removed, the schedule's retry, held by the failed send for the
// cut timer (its due time read from the status), takes the scheduled
// snapshot and commits the write; the schedule's failure clears and the status returns to
// fsync-required. Over the run no record write of the volume has an unknown
// outcome, and no session begins over an open one.
func TestBlock12Named_StoreSyncRefusesAScheduledSnapshot(t *testing.T) {
	p := newNamedProc(t)
	a := p.own()
	vol := p.h.start(t, "store-sync-scheduled", p.h.volume, p.args("s1", p.base, a, quietArgs...)...)
	c := p.serve(t, vol, a.nvme)
	defer c.close()
	opened := p.record(t)
	volumeID := opened.VolumeID.String()
	scheduled := func(h layout.Head) int {
		n := 0
		for _, s := range h.Snapshots {
			if s.Meta.Class == layout.ClassScheduled {
				n++
			}
		}
		return n
	}

	if err := p.env.cluster.fsConfigure("-locationPrefix="+p.env.chunkPath, "-fsync=false"); err != nil {
		t.Fatal(err)
	}
	c.write(t, 4, bytes.Repeat([]byte("sched-refused!!!"), 4096/16))
	c.flush(t)
	ctx, cancel := waits.Deadline(t, context.Background(), 60*time.Second)
	defer cancel()
	err := waits.Poll(ctx, "the scheduled attempt refused", 200*time.Millisecond, func(context.Context) (bool, error) {
		st := scheduledSnapshotStatus(t, a.status)
		return st.lastFailure == "store_not_synced" && st.attempts > 0, nil
	})
	if err != nil {
		st := scheduledSnapshotStatus(t, a.status)
		t.Fatalf("under a rule that does not fsync, after a guest write: the schedule's last failure %q after %d attempt(s) (%v); want store_not_synced; log ends:\n%s", st.lastFailure, st.attempts, err, vol.tail(30))
	}
	if policy, _ := storeSyncStatus(t, a.status); policy != "fsync-required-REFUSED" {
		t.Fatalf("after the refused scheduled attempt: storeSync %q; want fsync-required-REFUSED", policy)
	}
	if h := p.record(t); scheduled(h) != 0 || h.Position != opened.Position || h.Current == nil || opened.Current == nil || *h.Current != *opened.Current {
		t.Fatalf("the refused scheduled attempt moved the record: %d scheduled snapshot(s), position %d -> %d, image %v -> %v; want none and unchanged", scheduled(h), opened.Position, h.Position, opened.Current, h.Current)
	}

	// The refused upload counts as a send: the failed send holds the volume's
	// automatic cuts, this retry included, for the cut timer T (5 min by
	// default), longer than the schedule's own 1-minute backoff. The retry
	// is due EXACTLY at the failure's time + T (the status's own clock), and
	// the wait is bounded by that due time plus one schedule poll; never a
	// fixed sleep. T is a minimum before the retry, not a deadline for it.
	refused := scheduledSnapshotStatus(t, a.status)
	due := refused.nextDue
	if hold := durable.NamedCutTimerDefault; due.Sub(refused.failedAt) != hold {
		t.Fatalf("after the refusal at %s the scheduled retry is due at %s (%s later); want exactly the failed-send hold %s later", refused.failedAt.UTC().Format(time.RFC3339Nano), due.UTC().Format(time.RFC3339Nano), due.Sub(refused.failedAt), hold)
	}
	if err := p.env.cluster.fsConfigure("-locationPrefix="+p.env.chunkPath, "-delete"); err != nil {
		t.Fatal(err)
	}
	ctx2, cancel2 := waits.Deadline(t, context.Background(), time.Until(due.Add(30*time.Second)))
	defer cancel2()
	err = waits.Poll(ctx2, "the scheduled retry once the rule syncs", 500*time.Millisecond, func(context.Context) (bool, error) {
		h := p.record(t)
		st := scheduledSnapshotStatus(t, a.status)
		policy, _ := storeSyncStatus(t, a.status)
		return scheduled(h) > 0 && h.Position > opened.Position && st.present && st.lastFailure == "" && !st.lastOK.IsZero() && policy == "fsync-required", nil
	})
	if err != nil {
		h := p.record(t)
		st := scheduledSnapshotStatus(t, a.status)
		code, attempts := st.lastFailure, st.attempts
		policy, _ := storeSyncStatus(t, a.status)
		t.Fatalf("after the rule syncs again (the retry due at %s): %d scheduled snapshot(s), position %d (opened %d), the schedule's last failure %q after %d attempt(s), storeSync %q (%v); want a scheduled snapshot, the write committed, no failure, fsync-required; log ends:\n%s",
			due.UTC().Format(time.RFC3339), scheduled(h), h.Position, opened.Position, code, attempts, policy, err, vol.tail(30))
	}

	if ok := scheduledSnapshotStatus(t, a.status); ok.lastOK.Before(due) {
		t.Fatalf("the schedule's last success at %s is before the retry's due time %s; want the success at or after it (the hold kept)", ok.lastOK.UTC().Format(time.RFC3339Nano), due.UTC().Format(time.RFC3339Nano))
	}

	// One session at a time over the whole run: gen by gen with no gap, no unknown outcome, and
	// every session-begin finds no session open; a session ends only by a
	// write naming it.
	final := p.record(t)
	writes, unknown := headWrites(t, vol.log, volumeID)
	if len(unknown) > 0 {
		t.Fatalf("record writes of the volume with an unknown outcome: %v; want none", unknown)
	}
	open, at := "", opened.Gen
	for _, w := range writes {
		if w.to <= opened.Gen || w.from >= final.Gen {
			continue
		}
		if w.from != at {
			t.Fatalf("record write %v: want it from generation %d (the writes %v)", w, at, writes)
		}
		at = w.to
		switch {
		case w.kind == "session-begin":
			if open != "" {
				t.Fatalf("record write %v begins over the open session %q (the writes %v)", w, open, writes)
			}
			open = w.session
		case open != "" && w.session == open && w.activity == "idle":
			open = ""
		case open != "" && w.session != open:
			t.Fatalf("record write %v names another session while %q is open (the writes %v)", w, open, writes)
		}
	}
	if at != final.Gen || open != "" {
		t.Fatalf("the writes end at generation %d with session %q open; want generation %d, none open (%v)", at, open, final.Gen, writes)
	}
	p.noMaster(t)
	t.Logf("NAMED-STORE-SYNC-SCHEDULED: the scheduled attempt refused (store_not_synced), record unchanged at position %d; restored, the retry took the scheduled snapshot (generation %d)", opened.Position, final.Gen)
}
