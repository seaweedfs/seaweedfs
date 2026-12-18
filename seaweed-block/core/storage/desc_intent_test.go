package storage

// NOTE: on a non-Linux development host the same-boot
// cases here compare the fixed development identity (devCellBoot) with
// itself. That is development coverage only and proves nothing about a real
// suspend or reboot; the Linux runs and the explicit-UUID boot tests
// (desc_head_gate_test.go, desc_review811_test.go) cover real boot ids.

// (D) reds, candidate B: one checksummed intent cell.
// The cell's place in the file follows D2 (HELD): the cell is reached through
// declared seams that are placeholders today, so several of these reds fail
// at their setup; that is the point, they fail until the cell exists.

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func newPlainStore(t *testing.T) (string, *WALStore) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "v1.bin")
	s, err := CreateWALStore(path, 64, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	return path, s
}

type ioLog struct {
	mu  sync.Mutex
	evs []string
}

func (l *ioLog) record(t *testing.T) {
	t.Helper()
	old := descIOEventForTest
	descIOEventForTest = func(ev string, slot int) {
		l.mu.Lock()
		defer l.mu.Unlock()
		if slot >= 0 {
			ev += "@" + string(rune('A'+slot))
		}
		l.evs = append(l.evs, ev)
	}
	t.Cleanup(func() { descIOEventForTest = old })
}

func (l *ioLog) events() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.evs...)
}

// publicationShape checks that every slot write in evs is bracketed by B's
// protocol: an intent naming that slot and its sync before it; the slot's sync,
// then a retirement and its sync after it; and (when the log has an ack) the
// ack only after the retirement's sync.
func publicationShape(evs []string) string {
	seenSlot := false
	for i, e := range evs {
		if len(e) < 10 || e[:10] != "slot-write" {
			continue
		}
		seenSlot = true
		slot := e[len(e)-1:]
		j := i - 1
		if j < 1 || evs[j] != "cell-sync" || evs[j-1] != "cell-write-intent@"+slot {
			return "slot write " + e + " not preceded by its synced intent: " + join(evs)
		}
		if i+3 >= len(evs) || evs[i+1] != "slot-sync" || evs[i+2] != "cell-write-none" || evs[i+3] != "cell-sync" {
			return "slot write " + e + " not followed by slot-sync, retirement, cell-sync: " + join(evs)
		}
	}
	if !seenSlot {
		return "no slot write observed: " + join(evs)
	}
	for i, e := range evs {
		if e == "ack" && (i < 2 || evs[i-1] != "cell-sync" || evs[i-2] != "cell-write-none") {
			return "ack before the retirement's sync: " + join(evs)
		}
	}
	return ""
}

func join(s []string) string {
	var b bytes.Buffer
	for i, e := range s {
		if i > 0 {
			b.WriteString(" ")
		}
		b.WriteString(e)
	}
	return b.String()
}

// D1 (PubBegin / PubSlotWrite / PubRetire): every descriptor writer goes
// through B: intent + sync -> slot + sync -> retirement + sync -> ack.
func TestDescPublicationWritesIntentSlotRetirementBeforeAck(t *testing.T) {
	routes := []struct {
		name string
		run  func(t *testing.T, s *WALStore, path string) *WALStore
	}{
		{"holder Sync (W)", func(t *testing.T, s *WALStore, _ string) *WALStore {
			if _, err := s.Write(0, make([]byte, 4096)); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Sync(); err != nil {
				t.Fatal(err)
			}
			return s
		}},
		{"refreshW", func(t *testing.T, s *WALStore, _ string) *WALStore {
			// Lagged mode (set before the log): the Sync acknowledges W
			// without publishing it; refreshW then publishes it.
			if _, err := s.Write(0, make([]byte, 4096)); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Sync(); err != nil {
				t.Fatal(err)
			}
			if err := s.refreshW(); err != nil {
				t.Fatal(err)
			}
			return s
		}},
		{"layout claim", func(t *testing.T, s *WALStore, _ string) *WALStore {
			if err := s.SetLayoutIdentity("k", false); err != nil {
				t.Fatal(err)
			}
			return s
		}},
		{"SetWMode", func(t *testing.T, s *WALStore, _ string) *WALStore {
			m := WModeStrict
			if s.v3.pub.current().WMode == WModeStrict {
				m = 0
			}
			if err := s.SetWMode(m); err != nil {
				t.Fatal(err)
			}
			return s
		}},
		{"checkpoint", func(t *testing.T, s *WALStore, _ string) *WALStore {
			if _, err := s.Write(0, make([]byte, 4096)); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Sync(); err != nil {
				t.Fatal(err)
			}
			if err := s.flusher.flushOnce(); err != nil {
				t.Fatal(err)
			}
			return s
		}},
		{"recovery head", func(t *testing.T, s *WALStore, path string) *WALStore {
			_ = s.Close()
			s2, err := OpenWALStore(path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s2.Recover(); err != nil {
				t.Fatal(err)
			}
			return s2
		}},
	}
	for _, r := range routes {
		t.Run(r.name, func(t *testing.T) {
			path, s := newPlainStore(t)
			if r.name == "recovery head" {
				if _, err := s.Write(0, make([]byte, 4096)); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Sync(); err != nil {
					t.Fatal(err)
				}
			}
			if r.name == "refreshW" {
				if err := s.SetWMode(WModeLagged); err != nil {
					t.Fatal(err)
				}
			}
			var l ioLog
			l.record(t)
			s = r.run(t, s, path)
			defer s.Close()
			if why := publicationShape(l.events()); why != "" {
				t.Fatal(why)
			}
		})
	}
	t.Run("clear bump", func(t *testing.T) {
		t.Skip("covered by TestStep6ClearBumpPublishesThroughTheIntentCell (desc_step6_test.go), green since step 6")
	})
}

// D1, failures: a failure at each sync stops the publication there: no later
// step, no ack, and the Sync reports the error.
func TestDescPublicationFailureAtEachSyncStopsIt(t *testing.T) {
	for _, tc := range []struct {
		at      string
		forbids []string // events that must not follow the failure
	}{
		{"intent sync", []string{"slot-write", "ack"}},
		{"slot sync", []string{"cell-write-none", "ack"}},
		{"retirement sync", []string{"ack"}},
	} {
		t.Run(tc.at, func(t *testing.T) {
			_, s := newPlainStore(t)
			defer s.Close()
			boom := errors.New("injected " + tc.at + " EIO")
			var inj *injectedFsync
			switch tc.at {
			case "intent sync", "retirement sync":
				kind := map[string]string{"intent sync": "intent", "retirement sync": "none"}[tc.at]
				old := intentCellSyncErrForTest
				intentCellSyncErrForTest = func(k string) error {
					if k == kind {
						return boom
					}
					return nil
				}
				t.Cleanup(func() { intentCellSyncErrForTest = old })
			case "slot sync":
				inj = failNextSlotFsync(t, s)
			}
			var l ioLog
			l.record(t)
			if _, err := s.Write(0, make([]byte, 4096)); err != nil {
				t.Fatal(err)
			}
			_, err := s.Sync()
			if err == nil {
				t.Fatalf("Sync with a failing %s succeeded: %s", tc.at, join(l.events()))
			}
			if inj != nil {
				inj.mustHit(t, err)
			} else if !errors.Is(err, boom) {
				t.Fatalf("Sync failed with %v, not the injected %s error", err, tc.at)
			}
			evs := l.events()
			// The failure point: the sync the injection fails.
			failAt := -1
			for i, e := range evs {
				if (tc.at == "intent sync" && e == "cell-write-intent@A") || (tc.at == "intent sync" && e == "cell-write-intent@B") ||
					(tc.at == "slot sync" && len(e) >= 10 && e[:10] == "slot-write") ||
					(tc.at == "retirement sync" && e == "cell-write-none") {
					failAt = i
					break
				}
			}
			if failAt < 0 {
				t.Fatalf("the %s step was never reached: %s", tc.at, join(evs))
			}
			for _, e := range evs[failAt+1:] {
				for _, f := range tc.forbids {
					if len(e) >= len(f) && e[:len(f)] == f {
						t.Fatalf("after a failed %s the publication went on (%s): %s", tc.at, e, join(evs))
					}
				}
			}
		})
	}
}

// D2 (IClosed, invalid): a torn or unreadable cell refuses the open before
// any replay, with no fallback to the slots and no repair.
func TestDescOpenRefusesATornIntentCell(t *testing.T) {
	path, s := newPlainStore(t)
	_ = s.Close()
	if err := tearIntentCellForTest(path); err != nil {
		t.Fatalf("setup: tear the intent cell: %v", err)
	}
	s2, err := OpenWALStore(path)
	if err == nil {
		_ = s2.Close()
	}
	if !errors.Is(err, ErrDescriptorIntentInvalid) {
		t.Fatalf("open with a torn intent cell: %v; want ErrDescriptorIntentInvalid", err)
	}
	if _, st, _ := intentCellForTest(path); st != cellInvalid {
		t.Fatalf("the refused open changed the cell (state %v): no repair", st)
	}
}

// D3 (IClosed, absent; AutoEnroll FALSE): a store with no cell refuses; the
// open does not create the cell.
func TestDescOpenRefusesAnAbsentIntentCell(t *testing.T) {
	path, s := newPlainStore(t)
	_ = s.Close()
	if err := eraseIntentCellForTest(path); err != nil {
		t.Fatalf("setup: make the cell absent (a pre-D store): %v", err)
	}
	s2, err := OpenWALStore(path)
	if err == nil {
		_ = s2.Close()
	}
	// An ENROLLED store that lost its cell is operator recovery: the error is
	// not ErrDescriptorIntentAbsent and carries none of its re-enroll advice.
	if !errors.Is(err, ErrDescriptorIntentLost) || errors.Is(err, ErrDescriptorIntentAbsent) || strings.Contains(err.Error(), "enroll it after a fresh boot") {
		t.Fatalf("open with no intent cell: %v; want ErrDescriptorIntentLost (operator), without the re-enroll advice", err)
	}
	if _, st, _ := intentCellForTest(path); st != cellAbsent {
		t.Fatalf("the refused open created the cell (state %v): no automatic enrollment", st)
	}
}

// D4 (EnrollAfterBoot): enrollment writes a retired record (NoneR(0)) for an
// absent cell, offline; the store then opens. It rests on the external
// assumption ENROLL-AFTER-FRESH-BOOT (an operator procedure: a fresh boot and
// no earlier writer in it); the code does not detect it, and no same-boot
// refusal is claimed.
func TestDescEnrollThenOpens(t *testing.T) {
	// A PRE-(D) store: no slot carries the cell bit and the cell page is
	// zero (a store a pre-(D) binary created). A store this binary creates
	// is already enrolled, and an enrolled store that loses its cell
	// refuses for the operator, not re-enrollment (D2 r5).
	path := makePreDStore(t)
	if err := EnrollIntentCell(t.TempDir(), path); err != nil {
		t.Fatalf("enroll: %v", err)
	}
	// Retired seq 0, then the fenced pair is published through the bracket,
	// so the cell ends retired at a later seq.
	rec, st, err := intentCellForTest(path)
	if err != nil || st != cellValid || rec.Kind != "none" {
		t.Fatalf("after enrollment the cell is %+v state %v (%v); want a valid retired record", rec, st, err)
	}
	s2, err := OpenWALStore(path)
	if err != nil {
		t.Fatalf("open after enrollment: %v", err)
	}
	_ = s2.Close()
}

// injectedFsync fails the publisher's next slot fsyncs and counts them, so
// a test proves the injection actually ran and that the failing operation
// returned THIS error.
type injectedFsync struct {
	dst  slotIDV3 // the slot the next publication targets
	err  error
	mu   sync.Mutex
	hits int
}

func (f *injectedFsync) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hits
}

func (f *injectedFsync) mustHit(t *testing.T, err error) {
	t.Helper()
	if f.count() == 0 {
		t.Fatal("the injected slot fsync never ran")
	}
	if !errors.Is(err, f.err) {
		t.Fatalf("the failing operation returned %v, not the injected fsync error", err)
	}
}

// failNextSlotFsync makes the publisher's slot fsyncs fail from now on.
func failNextSlotFsync(t *testing.T, s *WALStore) *injectedFsync {
	t.Helper()
	p := s.v3.pub
	p.descMu.Lock()
	defer p.descMu.Unlock()
	inj := &injectedFsync{dst: slotB, err: errors.New("injected slot fsync EIO")}
	if p.curSlot == slotB {
		inj.dst = slotA
	}
	p.io.fsync = func() error {
		inj.mu.Lock()
		inj.hits++
		inj.mu.Unlock()
		return inj.err
	}
	return inj
}

// D5 (Untrusted): a current-boot intent excludes its destination: after a
// publication whose slot fsync failed, a same-boot reopen (the library path,
// no fault marker) selects the other slot, never the cached destination.
func TestDescSameBootOpenExcludesTheIntentDestination(t *testing.T) {
	path, s := newPlainStore(t)
	if _, err := s.Write(0, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	inj := failNextSlotFsync(t, s)
	dst := inj.dst
	if _, err := s.Write(1, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	_, err := s.Sync()
	inj.mustHit(t, err)
	_ = s.Close()
	s2, err := OpenWALStore(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()
	if got := s2.v3.pub.curSlot; got == dst {
		t.Fatalf("the same-boot reopen selected the intent's destination (slot %d), the cached uncertain write", got)
	}
}

// D8 (replaces the plan's first D8): with a current-boot
// intent the open chooses the other slot and the head writes ONLY the
// excluded destination, through a fresh intent; with no trusted slot left the
// open refuses.
func TestDescHeadRewritesOnlyTheExcludedDestination(t *testing.T) {
	t.Run("head targets the excluded destination via a fresh intent", func(t *testing.T) {
		path, s := newPlainStore(t)
		if _, err := s.Write(0, make([]byte, 4096)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		inj := failNextSlotFsync(t, s)
		dst := inj.dst
		if _, err := s.Write(1, make([]byte, 4096)); err != nil {
			t.Fatal(err)
		}
		_, err := s.Sync()
		inj.mustHit(t, err)
		_ = s.Close()
		var l ioLog
		l.record(t)
		s2, err := OpenWALStore(path)
		if err != nil {
			t.Fatal(err)
		}
		defer s2.Close()
		if _, err := s2.Recover(); err != nil {
			t.Fatal(err)
		}
		want := "slot-write@" + string(rune('A'+int(dst)))
		for _, e := range l.events() {
			if len(e) >= 10 && e[:10] == "slot-write" && e != want {
				t.Fatalf("the head wrote %s; want only the excluded destination (%s): %s", e, want, join(l.events()))
			}
		}
		if why := publicationShape(l.events()); why != "" {
			t.Fatal(why)
		}
	})
	t.Run("no trusted slot refuses", func(t *testing.T) {
		path, s := newPlainStore(t)
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		cur := s.v3.pub.curSlot
		_ = s.Close()
		dst := slotB
		if cur == slotB {
			dst = slotA
		}
		boot := mustCellBoot(t) // this boot as a cell records it (the dev identity off Linux)
		if err := writeIntentCellForTest(path, cellRecord{Boot: boot, Q: 1, Dst: int(dst), Kind: "intent"}); err != nil {
			t.Fatalf("setup: a current-boot intent on the other slot: %v", err)
		}
		// The only remaining candidate (cur) is made undecodable on the media.
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		off := int64(slotAOffsetV3)
		if cur == slotB {
			off = slotBOffsetV3
		}
		_, _ = f.WriteAt(bytes.Repeat([]byte{0x5a}, slotSizeV3), off)
		_ = f.Close()
		s2, err := OpenWALStore(path)
		if err == nil {
			_ = s2.Close()
		}
		if !errors.Is(err, ErrDescriptorNoTrustedSlot) {
			t.Fatalf("open with no trusted slot: %v; want ErrDescriptorNoTrustedSlot", err)
		}
	})
}

// D6 (Untrusted is ONLY a valid current-boot intent). On SETTLED media: an
// earlier boot's valid intent removes no candidate (the newest valid slot is
// selected, the destination included, and a torn destination falls back to
// the other); a RETIRED current-boot cell excludes nothing. The earlier-boot
// case rests on A-BOOT-ID-CACHE-GONE (operator procedure: the same host, no VM
// snapshot restore or migration).
func TestDescEarlierBootIntentRemovesNoCandidate(t *testing.T) {
	setup := func(t *testing.T) (string, slotIDV3) {
		path, s := newPlainStore(t)
		if _, err := s.Write(0, make([]byte, 4096)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		_ = s.Close()
		// The newest valid slot ON THE MEDIA, read after the close: the
		// close itself may publish further generations, so the publisher's
		// slot before it is not a stable answer.
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		_, newest, err := selectSlotV3(raw[slotAOffsetV3:slotAOffsetV3+slotSizeV3], raw[slotBOffsetV3:slotBOffsetV3+slotSizeV3], ossSlotImplAcceptor)
		if err != nil {
			t.Fatal(err)
		}
		return path, newest
	}
	t.Run("earlier-boot intent on the newest valid slot: selected", func(t *testing.T) {
		path, newest := setup(t)
		if err := writeIntentCellForTest(path, cellRecord{Boot: "aaaaaaaa-0000-4000-8000-00000000000a", Q: 5, Dst: int(newest), Kind: "intent"}); err != nil {
			t.Fatalf("setup: %v", err)
		}
		inBoot(t, "bbbbbbbb-0000-4000-8000-00000000000b")
		s2, err := OpenWALStore(path)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer s2.Close()
		if s2.v3.pub.curSlot != newest {
			t.Fatalf("selected slot %d; want the newest valid slot %d (an earlier-boot intent excludes nothing)", s2.v3.pub.curSlot, newest)
		}
	})
	t.Run("earlier-boot intent on a torn destination: falls back", func(t *testing.T) {
		path, newest := setup(t)
		if err := writeIntentCellForTest(path, cellRecord{Boot: "aaaaaaaa-0000-4000-8000-00000000000a", Q: 5, Dst: int(newest), Kind: "intent"}); err != nil {
			t.Fatalf("setup: %v", err)
		}
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		off := int64(slotAOffsetV3)
		if newest == slotB {
			off = slotBOffsetV3
		}
		_, _ = f.WriteAt(bytes.Repeat([]byte{0x5a}, slotSizeV3), off)
		_ = f.Close()
		inBoot(t, "bbbbbbbb-0000-4000-8000-00000000000b")
		s2, err := OpenWALStore(path)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer s2.Close()
		if s2.v3.pub.curSlot == newest {
			t.Fatal("selected the torn destination")
		}
	})
	t.Run("retired current-boot cell excludes nothing", func(t *testing.T) {
		path, newest := setup(t)
		boot := mustCellBoot(t) // this boot as a cell records it (the dev identity off Linux)
		if err := writeIntentCellForTest(path, cellRecord{Boot: boot, Q: 6, Dst: int(newest), Kind: "none"}); err != nil {
			t.Fatalf("setup: %v", err)
		}
		s2, err := OpenWALStore(path)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer s2.Close()
		if s2.v3.pub.curSlot != newest {
			t.Fatalf("selected slot %d; want %d (a retired cell excludes nothing)", s2.v3.pub.curSlot, newest)
		}
	})
}

// D9 (A-BOOT-ID-PROVENANCE): the boot id is read canonically; an UNKNOWN boot
// with an intent in the cell refuses the open (never read as an earlier boot).
func TestDescUnknownBootWithAnIntentRefuses(t *testing.T) {
	path, s := newPlainStore(t)
	_ = s.Close()
	if err := writeIntentCellForTest(path, cellRecord{Boot: "aaaaaaaa-0000-4000-8000-00000000000a", Q: 3, Dst: int(slotB), Kind: "intent"}); err != nil {
		t.Fatalf("setup: %v", err)
	}
	old := bootIDSource
	bootIDSource = func() (string, error) { return "", errors.New("injected: boot_id unreadable") }
	defer func() { bootIDSource = old }()
	s2, err := OpenWALStore(path)
	if err == nil {
		_ = s2.Close()
	}
	if !errors.Is(err, ErrBootIdentityUnknown) {
		t.Fatalf("open with an intent and an unknown boot: %v; want ErrBootIdentityUnknown", err)
	}
}

// bestDurableW decodes both slots from the settled file (no open) and
// returns the W of the newest decodable one; ok false when none decodes.
func bestDurableW(t *testing.T, path string) (w uint64, ok bool) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var best descriptorV3
	for _, off := range []int64{slotAOffsetV3, slotBOffsetV3} {
		b := make([]byte, slotSizeV3)
		if _, err := f.ReadAt(b, off); err != nil {
			t.Fatal(err)
		}
		if d, err := decodeSlotV3(b, nil); err == nil && (!ok || d.SlotGen > best.SlotGen) {
			best, ok = d, true
		}
	}
	return best.W, ok
}

// D7 (SvNoDescRollback, line 701; selLow, line 299) on a B-reachable image:
// X1 acknowledged (its W); X2's publication
// writes slot B and its injected fsync fails (unacknowledged); a same-boot
// reopen excludes B and keeps A; its head writes B and its injected fsync
// fails; the failed write settles TORN on the media; the next boot. Checked
// on the descriptor, before any replay: the best decodable durable slot of
// the settled image has W >= X1's W, and the next-boot open SELECTS W >=
// X1's W before Recover. Data after the replay is supplemental only. The
// only refusal accepted is the named no-trusted-slot refusal.
func TestDescNoRollbackBelowAckedAcrossTheHeadTear(t *testing.T) {
	path, ackedW, x1, x2 := d7SettledImage(t)
	if w, ok := bestDurableW(t, path); ok && w < ackedW {
		t.Fatalf("the best decodable durable slot has W %d below the acknowledged %d", w, ackedW)
	}

	inBoot(t, "cccccccc-0000-4000-8000-00000000000c")
	s3, err := OpenWALStore(path)
	if errors.Is(err, ErrDescriptorNoTrustedSlot) {
		return
	}
	if err != nil {
		t.Fatalf("next-boot open: %v (only the no-trusted-slot refusal is accepted)", err)
	}
	defer s3.Close()
	if w := s3.v3.pub.current().W; w < ackedW {
		t.Fatalf("the next-boot open selected W %d below the acknowledged %d (before any replay)", w, ackedW)
	}
	// Supplemental: after the replay, LBA 0 reads X1 or X2.
	if _, err := s3.Recover(); err != nil {
		t.Fatalf("next-boot recover: %v", err)
	}
	got, err := s3.Read(0)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, x1) && !bytes.Equal(got, x2) {
		t.Fatalf("LBA 0 reads neither X1 nor X2 (first byte %#x)", got[0])
	}
}

// d7SettledImage builds D7's B-reachable image up to the settled torn head
// write, and returns the path, X1's acknowledged W, and the two payloads.
// D7 and the auxiliary SvDescAvail test read the same image.
func d7SettledImage(t *testing.T) (string, uint64, []byte, []byte) {
	t.Helper()
	// A real boot id from the start: the next-boot open compares two real
	// ids (the development identity is not comparable with one).
	inBoot(t, "dddddddd-0000-4000-8000-00000000000d")
	path, s := newPlainStore(t)
	// Strict mode: every acknowledgement publishes its W, so the descriptor
	// carries the acknowledged frontier (ackCv).
	if s.v3.pub.current().WMode != WModeStrict {
		if err := s.SetWMode(WModeStrict); err != nil {
			t.Fatal(err)
		}
	}
	x1 := bytes.Repeat([]byte{0x11}, 4096)
	x2 := bytes.Repeat([]byte{0x22}, 4096)
	if _, err := s.Write(0, x1); err != nil {
		t.Fatal(err)
	}
	x1LSN, err := s.Sync()
	if err != nil {
		t.Fatal(err)
	}
	ackedW := s.v3.pub.current().W
	if ackedW == 0 || ackedW < x1LSN {
		t.Fatalf("setup: X1's Sync returned LSN %d but published W %d", x1LSN, ackedW)
	}
	var l ioLog
	l.record(t)
	inj := failNextSlotFsync(t, s)
	dst := inj.dst
	dstWrite := "slot-write@" + string(rune('A'+int(dst)))
	if _, err := s.Write(0, x2); err != nil {
		t.Fatal(err)
	}
	_, err = s.Sync()
	inj.mustHit(t, err)
	if !contains(l.events(), dstWrite) {
		t.Fatalf("X2's publication never wrote %s: %s", dstWrite, join(l.events()))
	}
	_ = s.Close()

	// Same boot: the reopen must keep the acknowledged slot, before Recover.
	s2, err := OpenWALStore(path)
	if err != nil {
		t.Fatalf("same-boot reopen: %v", err)
	}
	if got := s2.v3.pub.curSlot; got == dst {
		_ = s2.Close()
		t.Fatalf("the same-boot reopen selected the failed destination %d", got)
	}
	if w := s2.v3.pub.current().W; w < ackedW {
		_ = s2.Close()
		t.Fatalf("the same-boot reopen selected W %d below the acknowledged %d", w, ackedW)
	}
	var l2 ioLog
	l2.record(t)
	inj2 := failNextSlotFsync(t, s2)
	_, err = s2.Recover()
	inj2.mustHit(t, err)
	if !contains(l2.events(), dstWrite) {
		_ = s2.Close()
		t.Fatalf("the head never wrote the excluded destination %s: %s", dstWrite, join(l2.events()))
	}
	_ = s2.Close()
	// The head's failed write settles torn (B allows old, torn or new).
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	off := int64(slotAOffsetV3)
	if dst == slotB {
		off = slotBOffsetV3
	}
	if _, err := f.WriteAt(bytes.Repeat([]byte{0x5a}, slotSizeV3), off); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	return path, ackedW, x1, x2
}

func contains(evs []string, e string) bool {
	for _, x := range evs {
		if x == e {
			return true
		}
	}
	return false
}

// Auxiliary SvDescAvail (NOT a model claim, no matched mutation; D7
// takes no credit for it): on the same image at least one durable slot still
// decodes. Kept separate so a failure here is not read as a D7 failure.
func TestDescAuxiliaryADecodableSlotRemains(t *testing.T) {
	path, _, _, _ := d7SettledImage(t)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	decodable := 0
	for _, off := range []int{slotAOffsetV3, slotBOffsetV3} {
		if _, err := decodeSlotV3(raw[off:off+slotSizeV3], ossSlotImplAcceptor); err == nil {
			decodable++
		}
	}
	if decodable == 0 {
		t.Fatal("no durable slot decodes on D7's settled image (SvDescAvail)")
	}
}

// D10: the clear's target generation tgtG is
// fixed at locked->recovered (selected + 1) and DURABLY in the record (its
// file synced and its directory synced) before the bump; a resume after a
// death past a durable bump uses the persisted tgtG, never selected + 1
// again; a failed persistence of tgtG means no bump. Not covered by an
// existing test: TestC7FinishRunsInOrderAndReleasesTheLockLast counts bumps,
// not targets.
func withGenerationSeams(t *testing.T, selected *uint64, bump func(rec *faultRecord) error) {
	t.Helper()
	oldS, oldB, oldR, oldP, oldG := clearSelectedGeneration, clearBumpGeneration, clearRevalidateGeneration, clearPairGeneration, markerStoreGeneration
	t.Cleanup(func() {
		clearSelectedGeneration, clearBumpGeneration, clearRevalidateGeneration, clearPairGeneration = oldS, oldB, oldR, oldP
		markerStoreGeneration = oldG
	})
	// A cleared record is read against the doubled selected generation.
	markerStoreGeneration = func(*os.File) (uint64, error) { return *selected, nil }
	clearSelectedGeneration = func(*WALStore) (uint64, error) { return *selected, nil }
	clearRevalidateGeneration = func(*WALStore, *faultRecord) error { return nil }
	clearPairGeneration = func(*WALStore, *faultRecord) error { return nil }
	clearBumpGeneration = func(_ *WALStore, rec *faultRecord) error { return bump(rec) }
}

// durableRecords tracks, per marker path, the last record whose file AND
// directory sync both succeeded.
func durableRecords(t *testing.T) func(path string) (faultRecord, bool) {
	t.Helper()
	var mu sync.Mutex
	last := map[string][]byte{}
	old := writeDurableStepForTest
	writeDurableStepForTest = func(path string, data []byte, step string) {
		if step == "dir-synced" {
			mu.Lock()
			last[path] = append([]byte(nil), data...)
			mu.Unlock()
		}
	}
	t.Cleanup(func() { writeDurableStepForTest = old })
	return func(path string) (faultRecord, bool) {
		mu.Lock()
		defer mu.Unlock()
		b, ok := last[path]
		if !ok {
			return faultRecord{}, false
		}
		var r faultRecord
		if err := json.Unmarshal(b, &r); err != nil {
			t.Fatal(err)
		}
		return r, true
	}
}

func TestDescClearResumeUsesThePersistedTargetGeneration(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	markerPath := FaultMarkerPath(markerDir, path)
	durable := durableRecords(t)
	selected := uint64(7)
	var targets []uint64
	died := false
	withGenerationSeams(t, &selected, func(rec *faultRecord) error {
		onDisk, ok := durable(markerPath)
		if !ok || onDisk.TgtG == 0 || onDisk.TgtG != rec.TgtG {
			t.Errorf("the bump runs with tgtG %d; the last durably synced record holds %d (ok %v): not persisted first", rec.TgtG, onDisk.TgtG, ok)
		}
		targets = append(targets, rec.TgtG)
		if !died {
			died = true
			selected = rec.TgtG // the bump landed durably, then the tool died
			return errors.New("injected death after a durable bump")
		}
		return nil
	})
	inBoot(t, bootB)
	if _, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err == nil {
		t.Fatal("setup: the first clear attempt succeeded")
	}
	inBoot(t, bootC)
	if _, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path}); err != nil {
		t.Fatalf("the resumed clear: %v", err)
	}
	if len(targets) != 2 || targets[0] != 8 || targets[1] != 8 {
		t.Fatalf("bump targets %v; want [8 8] (fixed at recovered, reused on resume)", targets)
	}
}

func TestDescClearDoesNotBumpWhenTheTargetIsNotDurable(t *testing.T) {
	// The SYNC OPERATION itself reports the error: a
	// writer that ignored a real sync error would bump, and fail here.
	for _, step := range []string{"file sync", "dir sync"} {
		t.Run("fails at the "+step, func(t *testing.T) {
			path, markerDir := faultedInBoot(t, bootA)
			hit := false
			oldF, oldD := durableFileSync, durableDirSync
			t.Cleanup(func() { durableFileSync, durableDirSync = oldF, oldD })
			boom := errors.New("injected " + step + " EIO persisting tgtG")
			if step == "file sync" {
				durableFileSync = func(f *os.File, data []byte) error {
					if bytes.Contains(data, []byte(`"tgt_g"`)) {
						hit = true
						return boom
					}
					return oldF(f, data)
				}
			} else {
				durableDirSync = func(dir string, data []byte) error {
					if bytes.Contains(data, []byte(`"tgt_g"`)) {
						hit = true
						return boom
					}
					return oldD(dir, data)
				}
			}
			selected := uint64(7)
			bumps := 0
			withGenerationSeams(t, &selected, func(*faultRecord) error { bumps++; return nil })
			inBoot(t, bootB)
			_, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path})
			if !hit {
				t.Fatalf("no record write carried tgt_g (clear: %v, bumps %d)", err, bumps)
			}
			if !errors.Is(err, boom) || bumps != 0 {
				t.Fatalf("persisting tgtG failed at %s, yet the clear returned %v after %d bumps; want an error and no bump", step, err, bumps)
			}
		})
	}
}
