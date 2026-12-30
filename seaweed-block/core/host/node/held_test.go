package node

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/host/hold"
)

func TestJudgeAHeldVolume(t *testing.T) {
	h := &hold.Record{Format: 1, Volume: "v", Disk: "d1", Time: time.Unix(1, 0).UTC(), Operation: "sync", Error: "input/output error", Mark: "00112233aabbccdd"}
	for name, end := range map[string]verdict{
		"nothing is known": {retry: true, never: true}, "it may try again": {retry: true, reason: "named_store_unavailable"},
		"a guard is there too": {reason: "unclean_end"},
	} {
		if v := judgeHeld(nil, nil, end); v != end {
			t.Errorf("%s, not held: %+v; want %+v", name, v, end)
		}
		v := judgeHeld(h, nil, end)
		if v.retry || v.never || v.reason != "held" {
			t.Errorf("%s, held: %+v; want held, and no start", name, v)
		}
		for _, word := range []string{h.Disk, h.Operation, h.Error, "1970-01-01", "release-hold", h.Mark} {
			if !strings.Contains(v.detail, word) {
				t.Errorf("%s, held: %q does not say %q", name, v.detail, word)
			}
		}
		reason, again := "hold_unknown", true
		if end.reason == "unclean_end" { // that is certain, and closes the volume until the reboot
			reason, again = end.reason, false
		}
		if v := judgeHeld(nil, errors.New("the place is away"), end); v.retry != again || v.reason != reason {
			t.Errorf("%s, and nobody knows if it is held: %+v; want %s, tried again: %t", name, v, reason, again)
		}
	}
}

// The place of the holds is made before the first disk is taken. When it is gone
// later, holds may be gone with it, and an empty new place would say "not held".
func TestTheHoldsPlaceIsNotMadeAgain(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("who may write to the permits is asked on Linux")
	}
	permitsWere, holdsWere := permitDir, holdPlace
	t.Cleanup(func() { permitDir, holdPlace = permitsWere, holdsWere })
	for _, taken := range []bool{false, true} {
		root := t.TempDir()
		permitDir, holdPlace = filepath.Join(root, "disks"), filepath.Join(root, "holds")
		if err := os.Mkdir(permitDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if taken {
			if err := os.WriteFile(filepath.Join(permitDir, "d1"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		err := makeHoldPlace(os.Getgid())
		if _, there := os.Lstat(holdPlace); (there == nil) == taken {
			t.Errorf("a disk was taken: %t; the place: %v (%v)", taken, there, err)
		}
		if _, held := held("0123456789abcdef0123456789abcdef"); taken && !held {
			t.Error("without its place a volume is shown as not held")
		}
	}
}

// The guard stands for a release that does not come to its end. One that was there
// before is not the release's own and stays; without its place nothing is released.
func TestAReleaseIsGuarded(t *testing.T) {
	const id = "0123456789abcdef0123456789abcdef"
	holdsWere, guardsWere := holdPlace, guardPlace
	t.Cleanup(func() { holdPlace, guardPlace = holdsWere, guardsWere })
	n := &Node{boot: thisBoot}
	reason := func() string { v, _ := n.closedHere(id); return v.reason }
	for _, before := range []bool{false, true} {
		holdPlace, guardPlace = t.TempDir(), t.TempDir()
		if before {
			if err := os.WriteFile(filepath.Join(guardPlace, id), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		done, err := guardRelease(id)
		if err != nil {
			t.Fatal(err)
		}
		if r := reason(); r != "unclean_end" {
			t.Errorf("a guard before: %t; while the hold is taken away: %q; want unclean_end", before, r)
		}
		if v, closed := n.closedHere("f" + id[1:]); closed {
			t.Errorf("another volume: %+v; want nothing against it", v)
		}
		if err := done(); err != nil {
			t.Fatal(err)
		}
		if guarded(id) != before {
			t.Errorf("a guard before: %t; after the release: %t", before, guarded(id))
		}
	}
	guardPlace = filepath.Join(t.TempDir(), "away")
	if _, err := guardRelease(id); !errors.Is(err, errNoGuard) {
		t.Errorf("without the guards' place: %v; want %v", err, errNoGuard)
	}
	if _, err := os.Lstat(guardPlace); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the guards' place was made: %v", err)
	}
}
