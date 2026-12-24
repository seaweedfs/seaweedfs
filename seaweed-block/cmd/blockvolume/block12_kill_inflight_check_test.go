package main_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
	"strings"
	"testing"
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
