package main_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The rule of the kill-with-writes-in-flight row
// (block12_named_kill_inflight_integration_test.go), kept apart so its red
// control runs without the binaries.

// A guest write is SENT before it is issued, ANSWERED once its write command
// returned success, FLUSHED once a flush after it returned success.
const (
	killSent = iota
	killAnswered
	killFlushed
)

type killWrite struct {
	sum   [32]byte
	state int
}

// killHistory is every write the guest sent, in order, by block.
type killHistory map[uint64][]killWrite

func (h killHistory) sent(lba uint64, data []byte) {
	h[lba] = append(h[lba], killWrite{sum: sha256.Sum256(data)})
}

// answered marks the block's last write answered.
func (h killHistory) answered(lba uint64) { h[lba][len(h[lba])-1].state = killAnswered }

// flushed marks every answered write flushed (a flush returned success).
func (h killHistory) flushed() {
	for _, ws := range h {
		for i := range ws {
			if ws[i].state == killAnswered {
				ws[i].state = killFlushed
			}
		}
	}
}

// inFlight counts the writes sent after the last flush: answered and not
// flushed, and sent and not answered.
func (h killHistory) inFlight() (answered, unanswered int) {
	for _, ws := range h {
		for _, w := range ws {
			switch w.state {
			case killAnswered:
				answered++
			case killSent:
				unanswered++
			}
		}
	}
	return answered, unanswered
}

// settle replaces each block's history by the one content read after a
// restart: what the next round's writes are judged against.
func (h killHistory) settle(read map[uint64][]byte) {
	for lba, b := range read {
		h[lba] = []killWrite{{sum: sha256.Sum256(b), state: killFlushed}}
	}
}

// killCounts are the blocks compared after a restart, by what their last
// answered write was, and the blocks whose last write went unanswered.
type killCounts struct{ flushed, answeredUnflushed, unanswered int }

func (c killCounts) total() int { return c.flushed + c.answeredUnflushed + c.unanswered }

// killCheck reads every block the guest wrote. A process kill loses no
// ANSWERED write, flushed or not (README, "One system, four ideas", point
// 2): a block holds its last answered content (zeros if none was answered),
// or one content sent after it and not answered. An older content, a torn
// block (sectors of two writes) or zeros where a write was answered equal
// none of them. The error names the block and which kind of write it lost.
func killCheck(h killHistory, read func(lba uint64) ([]byte, error)) (killCounts, error) {
	var c killCounts
	lbas := make([]uint64, 0, len(h))
	for lba := range h {
		lbas = append(lbas, lba)
	}
	sort.Slice(lbas, func(i, j int) bool { return lbas[i] < lbas[j] })
	for _, lba := range lbas {
		got, err := read(lba)
		if err != nil {
			return c, fmt.Errorf("block %d: %w", lba, err)
		}
		ws := h[lba]
		last := -1
		for i, w := range ws {
			if w.state != killSent {
				last = i
			}
		}
		ok := map[[32]byte]bool{}
		if last < 0 {
			ok[sha256.Sum256(make([]byte, 4096))] = true
		} else {
			ok[ws[last].sum] = true
		}
		for _, w := range ws[last+1:] {
			ok[w.sum] = true
		}
		if !ok[sha256.Sum256(got)] {
			kind := "no write answered: neither zeros nor a sent content"
			switch {
			case last >= 0 && ws[last].state == killFlushed:
				kind = "LOST AN ANSWERED FLUSHED WRITE"
			case last >= 0:
				kind = "LOST AN ANSWERED UNFLUSHED WRITE (a finding against the README's process-kill sentence)"
			}
			return c, fmt.Errorf("block %d: %s: it reads %s, which is not its last answered content nor one sent after it (%s)",
				lba, kind, killShort(sha256.Sum256(got)), killStates(ws))
		}
		switch {
		case last == len(ws)-1 && ws[last].state == killFlushed:
			c.flushed++
		case last == len(ws)-1:
			c.answeredUnflushed++
		default:
			c.unanswered++
		}
	}
	return c, nil
}

func killShort(s [32]byte) string { return fmt.Sprintf("%x", s[:6]) }

func killStates(ws []killWrite) string {
	parts := make([]string, len(ws))
	for i, w := range ws {
		parts[i] = killShort(w.sum) + ":" + [...]string{"sent", "answered", "flushed"}[w.state]
	}
	return strings.Join(parts, " ")
}

// killRound is one kill's evidence, taken under the writer's lock AT THE
// SIGNAL (not after the reap), and what the read after the restart showed.
type killRound struct {
	kase          string // the command the attempt chose to kill at: "write" or "flush"
	flushedAcks   int    // this round's writes a flush covered before the signal
	unflushedAcks int    // this round's answered writes no flush covered at the signal
	open          string // the command outstanding at the signal: "write" or "flush"
	openLeft      bool   // its request had wholly left (header and data sent) before the signal
	errBefore     error  // a command failed before the signal
	completion    error  // the volume answered a command with a failed completion
	openLost      bool   // the outstanding write's answer was lost to a closed connection AFTER the signal
	ambiguous     string // a command ended in a way that says nothing (a timeout, a malformed answer)
	sentAfter     int    // requests that finished leaving after the signal
	answeredAfter int    // answers that arrived after the signal (answered before the death, or not: ambiguous)
	sigkill       bool   // the process's exit status says SIGKILL
	checked       int    // blocks compared after the restart whose last answered write is this round's, unflushed
}

// killJudge: a failed command before the signal or a death by anything but
// SIGKILL is a FAILURE of the attempt (err). Otherwise the kill is JUDGED
// only with fresh flushed and unflushed answers this round, a WRITE whose
// request wholly left before the signal and was still unanswered at it, no
// request leaving and no answer arriving after it, and an unflushed block
// read back; any other attempt is NOT JUDGED (why), never a pass.
func killJudge(r killRound) (judged bool, why string, err error) {
	switch {
	case r.completion != nil:
		return false, "", fmt.Errorf("the volume answered with a failed completion: %w", r.completion)
	case r.errBefore != nil:
		return false, "", fmt.Errorf("a guest command failed before the kill: %w", r.errBefore)
	case !r.sigkill:
		return false, "", errors.New("the process did not die by SIGKILL")
	case r.flushedAcks == 0:
		return false, "no write of this round was flushed and answered before the kill", nil
	case r.unflushedAcks == 0:
		return false, "no answered, unflushed write of this round at the kill", nil
	case r.kase != "write" && r.kase != "flush":
		return false, fmt.Sprintf("no chosen command (%q)", r.kase), nil
	case r.open != r.kase:
		return false, fmt.Sprintf("the command outstanding at the kill was %q, not the chosen %s", r.open, r.kase), nil
	case !r.openLeft:
		return false, "the outstanding " + r.kase + " had not wholly left before the kill", nil
	case r.ambiguous != "":
		return false, "a command ended ambiguously: " + r.ambiguous, nil
	case !r.openLost:
		return false, "the outstanding " + r.kase + " did not end by a connection lost after the kill", nil
	case r.sentAfter > 0:
		return false, fmt.Sprintf("%d request(s) finished leaving after the kill", r.sentAfter), nil
	case r.answeredAfter > 0:
		return false, fmt.Sprintf("%d answer(s) arrived after the kill: the timing is ambiguous", r.answeredAfter), nil
	case r.checked == 0:
		return false, "no answered, unflushed block was read back after the restart", nil
	}
	return true, "", nil
}

// The end of one command's answer, classified from the time it RETURNED
// (taken before the writer relocks) and the SIGNAL'S BRACKET: the time just
// before the signal was sent and the time its call returned, both under the
// writer's lock (the lock cannot stop a socket read inside it):
//   - "answered": success;
//   - "completion": the volume answered with a failed status (completion
//     says so): a failure of the row whatever the lock order;
//   - "lost": the connection closed (EOF, reset, broken pipe, closed) and
//     the end returned STRICTLY AFTER the signal's call returned: the
//     kill's doing;
//   - "before": any other end that returned before the signal was sent: a
//     failure;
//   - "ambiguous": an end that returned inside the bracket (unknown, never
//     an answer), a timeout or a malformed answer after it.
func killAnswerEnd(err error, completion bool, returned, sigFrom, sigTo time.Time, signaled bool) string {
	switch {
	case err == nil:
		return "answered"
	case completion:
		return "completion"
	case !signaled || !returned.After(sigFrom):
		return "before"
	case !returned.After(sigTo):
		return "ambiguous"
	}
	if connectionClosed(err) {
		return "lost"
	}
	return "ambiguous"
}

// connectionClosed: err says that the connection closed (EOF, reset, broken
// pipe, closed), not that a wait on it timed out.
func connectionClosed(err error) bool {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return false
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) || errors.Is(err, net.ErrClosed)
}

// killBlock is a block no other write repeats: every 512-byte sector
// carries the round, the sequence number and the block, so a block made of
// sectors of two writes equals neither.
func killBlock(round, seq int, lba uint64) []byte {
	b := make([]byte, 4096)
	for s := 0; s < 8; s++ {
		sec := b[s*512 : (s+1)*512]
		binary.BigEndian.PutUint64(sec[0:], uint64(round))
		binary.BigEndian.PutUint64(sec[8:], uint64(seq))
		binary.BigEndian.PutUint64(sec[16:], lba)
		binary.BigEndian.PutUint64(sec[24:], uint64(s))
		copy(sec[32:], bytes.Repeat([]byte("kill-in-flight!!"), 30))
	}
	return b
}

// TestKillCheckRule is the row's red control: an answered block changed or
// dropped on the way back turns the check red by its name, flushed or not;
// so do an older answered content and a torn block. A sent, unanswered
// write may read old or new.
func TestKillCheckRule(t *testing.T) {
	// Block 1 flushed; block 2 written twice, both flushed; block 3 flushed,
	// then answered unflushed; block 4 flushed, then sent unanswered.
	mk := func() (killHistory, map[uint64][]byte) {
		h, disk := killHistory{}, map[uint64][]byte{}
		put := func(lba uint64, seq int, state int) {
			b := killBlock(0, seq, lba)
			h.sent(lba, b)
			if state >= killAnswered {
				h.answered(lba)
				disk[lba] = b
			}
		}
		put(1, 1, killAnswered)
		put(2, 2, killAnswered)
		put(2, 3, killAnswered)
		put(3, 4, killAnswered)
		put(4, 5, killAnswered)
		h.flushed()
		put(3, 6, killAnswered)
		put(4, 7, killSent)
		return h, disk
	}
	read := func(disk map[uint64][]byte) func(uint64) ([]byte, error) {
		return func(lba uint64) ([]byte, error) {
			if b, ok := disk[lba]; ok {
				return b, nil
			}
			return make([]byte, 4096), nil
		}
	}
	h, disk := mk()
	if c, err := killCheck(h, read(disk)); err != nil || c != (killCounts{flushed: 2, answeredUnflushed: 1, unanswered: 1}) {
		t.Errorf("the unanswered write read old: %+v, %v; want 2 flushed, 1 answered unflushed, 1 unanswered", c, err)
	}
	disk[4] = killBlock(0, 7, 4)
	if _, err := killCheck(h, read(disk)); err != nil {
		t.Fatalf("the unanswered write read new: %v", err)
	}
	for _, c := range []struct {
		name, want string
		plant      func(disk map[uint64][]byte)
	}{
		{"an answered flushed block dropped", "block 1: LOST AN ANSWERED FLUSHED WRITE", func(d map[uint64][]byte) { delete(d, 1) }},
		{"an answered flushed block changed", "block 1: LOST AN ANSWERED FLUSHED WRITE", func(d map[uint64][]byte) { d[1] = killBlock(9, 9, 1) }},
		{"an older answered content", "block 2: LOST AN ANSWERED FLUSHED WRITE", func(d map[uint64][]byte) { d[2] = killBlock(0, 2, 2) }},
		{"an answered unflushed block back at its flushed content", "block 3: LOST AN ANSWERED UNFLUSHED WRITE", func(d map[uint64][]byte) { d[3] = killBlock(0, 4, 3) }},
		{"an answered unflushed block dropped", "block 3: LOST AN ANSWERED UNFLUSHED WRITE", func(d map[uint64][]byte) { delete(d, 3) }},
		{"a torn unanswered block", "block 4: LOST AN ANSWERED FLUSHED WRITE", func(d map[uint64][]byte) {
			b := append([]byte(nil), killBlock(0, 5, 4)...)
			copy(b[2048:], killBlock(0, 7, 4)[2048:])
			d[4] = b
		}},
	} {
		h, disk := mk()
		c.plant(disk)
		if _, err := killCheck(h, read(disk)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: got %v; want an error containing %q", c.name, err, c.want)
		}
	}
}

// TestKillJudge is the red control of the kill's evidence: each attempt
// listed here is NOT JUDGED or failed, never a pass.
func TestKillJudge(t *testing.T) {
	good := killRound{kase: "write", flushedAcks: 8, unflushedAcks: 2, open: "write", openLeft: true, openLost: true, sigkill: true, checked: 2}
	if ok, why, err := killJudge(good); !ok || err != nil {
		t.Fatalf("a good kill: judged %t (%s, %v)", ok, why, err)
	}
	flush := good
	flush.kase, flush.open = "flush", "flush"
	if ok, why, err := killJudge(flush); !ok || err != nil {
		t.Fatalf("a good kill at a flush: judged %t (%s, %v)", ok, why, err)
	}
	for _, c := range []struct {
		name string
		mod  func(r *killRound)
		fail bool
	}{
		{"zero answers (nothing flushed)", func(r *killRound) { r.flushedAcks = 0 }, false},
		{"zero answers (nothing unflushed)", func(r *killRound) { r.unflushedAcks = 0 }, false},
		{"a write that failed before it left", func(r *killRound) { r.errBefore = errors.New("send header") }, true},
		{"a write not wholly sent at the kill", func(r *killRound) { r.openLeft = false }, false},
		{"only a flush outstanding at a chosen write", func(r *killRound) { r.open = "flush" }, false},
		{"a write outstanding at a chosen flush", func(r *killRound) { r.kase = "flush" }, false},
		{"no chosen command", func(r *killRound) { r.kase = "" }, false},
		{"nothing outstanding", func(r *killRound) { r.open = "" }, false},
		{"a request sent after the kill", func(r *killRound) { r.sentAfter = 1 }, false},
		{"an answer after the kill", func(r *killRound) { r.answeredAfter = 1 }, false},
		{"not killed by SIGKILL", func(r *killRound) { r.sigkill = false }, true},
		{"no unflushed block read back", func(r *killRound) { r.checked = 0 }, false},
		{"a failed completion", func(r *killRound) { r.completion = errors.New("status 0x6") }, true},
		{"an ambiguous end", func(r *killRound) { r.ambiguous = "timeout" }, false},
		{"the outstanding write not lost to the kill", func(r *killRound) { r.openLost = false }, false},
	} {
		r := good
		c.mod(&r)
		ok, why, err := killJudge(r)
		if ok || (err != nil) != c.fail || (!c.fail && why == "") {
			t.Errorf("%s: judged %t, why %q, err %v; want not judged (fail %t)", c.name, ok, why, err, c.fail)
		}
	}
}

// TestKillAnswerEnd is the red control of the answer's end: a failed
// completion that returned before the signal but waited on the writer's
// lock until after it is still a failure; a lost connection counts only
// when it returned after the signal's call returned (inside the bracket it
// is unknown); a timeout is not judged.
func TestKillAnswerEnd(t *testing.T) {
	from, to := time.Unix(100, 0), time.Unix(100, 0).Add(2*time.Millisecond) // the signal's bracket
	before, inside, after := from.Add(-time.Millisecond), from.Add(time.Millisecond), to.Add(time.Millisecond)
	reset := fmt.Errorf("nvme Write response: %w", &net.OpError{Op: "read", Err: syscall.ECONNRESET})
	timeout := fmt.Errorf("nvme Write response: %w", &net.OpError{Op: "read", Err: timeoutErr{}})
	for _, c := range []struct {
		name       string
		err        error
		completion bool
		returned   time.Time
		signaled   bool
		want       string
	}{
		{"success", nil, false, after, true, "answered"},
		{"a failed completion returned before the signal, waiting on the lock", errors.New("status 0x6"), true, before, true, "completion"},
		{"a failed completion after the signal", errors.New("status 0x6"), true, after, true, "completion"},
		{"EOF after the signal", fmt.Errorf("x: %w", io.EOF), false, after, true, "lost"},
		{"a reset after the signal", reset, false, after, true, "lost"},
		{"a reset returned before the signal, waiting on the lock", reset, false, before, true, "before"},
		{"EOF with no signal", fmt.Errorf("x: %w", io.EOF), false, after, false, "before"},
		{"a reset returned inside the signal's bracket", reset, false, inside, true, "ambiguous"},
		{"a reset returned at the bracket's end", reset, false, to, true, "ambiguous"},
		{"a failed completion inside the bracket", errors.New("status 0x6"), true, inside, true, "completion"},
		{"a timeout after the signal", timeout, false, after, true, "ambiguous"},
		{"a malformed answer after the signal", errors.New("nvme Write response: type 7"), false, after, true, "ambiguous"},
	} {
		if got := killAnswerEnd(c.err, c.completion, c.returned, from, to, c.signaled); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }
