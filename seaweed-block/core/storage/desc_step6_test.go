package storage

// Step 6 reds: the clear's
// generation in the descriptor. PRODUCT
// seams, no doubles: these fail at the refusing seams until the format is
// cleared and steps 1-6 land. A contract map, NOT behavioural
// evidence. The D1 "clear bump" route is this file's first test.

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"
)

// clearTrace is ONE ordered log of the descriptor publisher's I/O events and
// the durable fault-record writes ("marker:<phase>:<step>"), so the bump's
// publication can be bounded by the recovered and bumped record writes.
type clearTrace struct {
	mu  sync.Mutex
	evs []string
	// the target decoded from the recovered record's dir-synced write, frozen
	recoveredTgt uint64
}

func (c *clearTrace) add(e string) {
	c.mu.Lock()
	c.evs = append(c.evs, e)
	c.mu.Unlock()
}

func (c *clearTrace) record(t *testing.T, markerPath string) {
	t.Helper()
	oldIO, oldWD := descIOEventForTest, writeDurableStepForTest
	descIOEventForTest = func(ev string, slot int) {
		if slot >= 0 {
			ev += "@" + string(rune('A'+slot))
		}
		c.add(ev)
	}
	writeDurableStepForTest = func(path string, data []byte, step string) {
		if path != markerPath {
			return
		}
		var r faultRecord
		if json.Unmarshal(data, &r) != nil {
			c.add("marker:undecodable:" + step)
			return
		}
		if r.Phase == clearPhaseRecovered && step == "dir-synced" {
			c.mu.Lock()
			if c.recoveredTgt == 0 {
				c.recoveredTgt = r.TgtG // frozen at the first durable recovered write
			}
			c.mu.Unlock()
		}
		c.add("marker:" + r.Phase + ":" + step)
	}
	t.Cleanup(func() { descIOEventForTest, writeDurableStepForTest = oldIO, oldWD })
}

func (c *clearTrace) events() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.evs...)
}

// bumpWindow returns the events strictly between the durable recovered
// record (its dir-synced write) and the first bumped record write (its
// file-synced step): the bump's own publication. ok is false when either
// boundary is missing.
func bumpWindow(evs []string) (window []string, ok bool) {
	from, to := -1, -1
	for i, e := range evs {
		if from < 0 && e == "marker:"+clearPhaseRecovered+":dir-synced" {
			from = i
		}
		if from >= 0 && e == "marker:"+clearPhaseBumped+":file-synced" {
			to = i
			break
		}
	}
	if from < 0 || to < 0 {
		return nil, false
	}
	return evs[from+1 : to], true
}

// Control for bumpWindow + publicationShape: a trace that
// KEEPS the recovery head's publication but OMITS the bump's events must
// fail; the same trace with the bump's publication in the window passes.
func TestStep6BumpWindowControl(t *testing.T) {
	recovery := []string{"cell-write-intent@B", "cell-sync", "slot-write@B", "slot-sync", "cell-write-none", "cell-sync"}
	bump := []string{"cell-write-intent@A", "cell-sync", "slot-write@A", "slot-sync", "cell-write-none", "cell-sync"}
	head := append(append([]string{}, recovery...), "marker:"+clearPhaseRecovered+":file-synced", "marker:"+clearPhaseRecovered+":dir-synced")
	tail := []string{"marker:" + clearPhaseBumped + ":file-synced", "marker:" + clearPhaseBumped + ":dir-synced"}
	without := append(append([]string{}, head...), tail...)
	if w, ok := bumpWindow(without); !ok || publicationShape(w) == "" {
		t.Fatalf("a trace with the recovery publication but no bump publication passed: window %v", w)
	}
	with := append(append(append([]string{}, head...), bump...), tail...)
	if w, ok := bumpWindow(with); !ok || publicationShape(w) != "" {
		t.Fatalf("a trace with the bump publication failed: window %v: %s", w, publicationShape(w))
	}
	if _, ok := bumpWindow(recovery); ok {
		t.Fatal("a trace without the marker boundaries produced a window")
	}
}

// D1 clear-bump route (PubBegin/PubSlotWrite/PubRetire):
// a product clear publishes ITS BUMP through the intent cell: intent + sync,
// slot + sync, retirement + sync, between the durable recovered record and
// the first bumped record write. The clear must complete (Cleared) and its
// Recover must have been observed.
func TestStep6ClearBumpPublishesThroughTheIntentCell(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	inBoot(t, bootB)
	var c clearTrace
	c.record(t, FaultMarkerPath(markerDir, path))
	recovered := false
	res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path,
		afterRecoverForTest: func(*WALStore) error { recovered = true; return nil }})
	if err != nil || !res.Cleared {
		t.Fatalf("product clear: %+v %v", res, err)
	}
	if !recovered {
		t.Fatal("the clear's Recover was not observed")
	}
	w, ok := bumpWindow(c.events())
	if !ok {
		t.Fatalf("no recovered dir-synced / bumped file-synced boundary pair: %v", c.events())
	}
	if why := publicationShape(w); why != "" {
		t.Fatalf("the bump's publication: %s", why)
	}
}

// The finish reads tgtG: the target decoded from the durable
// recovered write is one above the generation selected before the bump, and
// the reopen selects exactly it.
func TestStep6ReopenSelectsTheTargetGeneration(t *testing.T) {
	path, markerDir := faultedInBoot(t, bootA)
	inBoot(t, bootB)
	var c clearTrace
	c.record(t, FaultMarkerPath(markerDir, path))
	var before uint64
	var beforeErr error
	res, err := ClearFault(ClearFaultOptions{MarkerDir: markerDir, StorePath: path,
		afterRecoverForTest: func(s *WALStore) error {
			before, beforeErr = clearSelectedGeneration(s)
			return nil
		}})
	if err != nil || !res.Cleared {
		t.Fatalf("product clear: %+v %v", res, err)
	}
	if beforeErr != nil {
		t.Fatalf("selected generation before the bump: %v", beforeErr)
	}
	c.mu.Lock()
	target := c.recoveredTgt
	c.mu.Unlock()
	s, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s.Close()
	after, err := clearSelectedGeneration(s)
	if err != nil {
		t.Fatalf("selected generation after the clear: %v", err)
	}
	if target == 0 || target != before+1 || after != target {
		t.Fatalf("generations: before %d, durable recovered target %d, selected after reopen %d; want after = target = before+1", before, target, after)
	}
}

// The finish's revalidation (step 'revalidated'): a store whose selected
// generation is not the record's target is refused.
func TestStep6RevalidateRefusesAWrongGeneration(t *testing.T) {
	path, s := newPlainStore(t)
	_ = path
	defer s.Close()
	sel, err := clearSelectedGeneration(s)
	if err != nil {
		t.Fatalf("selected generation: %v", err)
	}
	rec := faultRecord{Version: 1, Phase: clearPhaseBumped, TgtG: sel + 5}
	if err := clearRevalidateGeneration(s, &rec); !errors.Is(err, ErrClearRecordMismatch) {
		t.Fatalf("revalidate with a wrong target: %v; want ErrClearRecordMismatch", err)
	}
	rec.TgtG = sel
	if err := clearRevalidateGeneration(s, &rec); err != nil {
		t.Fatalf("revalidate with the selected generation as target: %v; want nil", err)
	}
}
