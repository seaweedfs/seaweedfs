package storage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// passVolume stands in for the record: compare marks a chunk known in memory;
// WriteThrough makes the marks below end durable (its page written). A crash
// keeps only the durable marks.
type passVolume struct {
	mu        sync.Mutex
	known     map[uint64]bool // in memory
	durable   map[uint64]bool // on a written page
	compares  map[uint64]int
	failWrite func(end uint64) error
}

func newPassVolume() *passVolume {
	return &passVolume{known: map[uint64]bool{}, durable: map[uint64]bool{}, compares: map[uint64]int{}}
}

func (v *passVolume) WriteThrough(end uint64) error {
	if v.failWrite != nil {
		if err := v.failWrite(end); err != nil {
			return err
		}
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	for c := range v.known {
		if c < end {
			v.durable[c] = true
		}
	}
	return nil
}

func (v *passVolume) compare(_ context.Context, chunk uint64) (bool, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.compares[chunk]++
	if v.known[chunk] {
		return false, nil
	}
	v.known[chunk] = true
	return true, nil
}

// crash keeps what is on disk: the durable marks.
func (v *passVolume) crash() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.known = map[uint64]bool{}
	for c := range v.durable {
		v.known[c] = true
	}
	v.failWrite = nil
}

// Row 119: the pages of the chunks behind the cursor are written before the
// cursor. The pages' write fails (a crash) at the second persist: after it,
// every chunk behind the persisted cursor must still be known.
func TestUpgradePassCursorFollowsThePagesBehindIt(t *testing.T) {
	dir := t.TempDir()
	v := newPassVolume()
	writes := 0
	v.failWrite = func(uint64) error {
		writes++
		if writes == 2 {
			return errors.New("crash before the pages")
		}
		return nil
	}
	p, err := newUpgradePass(dir, 7, 200, v, v.compare)
	if err != nil {
		t.Fatal(err)
	}
	p.persistEvery = 50
	if err := p.Run(context.Background()); err == nil {
		t.Fatal("the pass ignored the failed page write")
	}
	v.crash()
	c, err := readUpgradePassCursor(dir, 7)
	if err != nil {
		t.Fatal(err)
	}
	if c.Next == 0 {
		t.Fatal("no cursor persisted before the crash; the control needs one")
	}
	for chunk := uint64(0); chunk < c.Next; chunk++ {
		if !v.known[chunk] {
			t.Fatalf("chunk %d is behind the persisted cursor %d but still unknown after the crash", chunk, c.Next)
		}
	}
}

// Row 121: a restart continues at the persisted cursor and repeats nothing
// behind it.
func TestUpgradePassRestartContinuesAtTheCursor(t *testing.T) {
	dir := t.TempDir()
	v := newPassVolume()
	p, err := newUpgradePass(dir, 7, 300, v, v.compare)
	if err != nil {
		t.Fatal(err)
	}
	p.persistEvery = 50
	ctx, cancel := context.WithCancel(context.Background())
	stopAt := uint64(120)
	p.compare = func(c context.Context, chunk uint64) (bool, error) {
		if chunk == stopAt {
			cancel()
			return false, c.Err()
		}
		return v.compare(c, chunk)
	}
	if err := p.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("first run: %v", err)
	}
	v.crash()
	cur, _ := readUpgradePassCursor(dir, 7)
	if cur.Next != 100 {
		t.Fatalf("persisted cursor %d, want 100", cur.Next)
	}
	before := map[uint64]int{}
	for k, n := range v.compares {
		before[k] = n
	}
	q, err := newUpgradePass(dir, 7, 300, v, v.compare)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	for chunk := uint64(0); chunk < cur.Next; chunk++ {
		if v.compares[chunk] != before[chunk] {
			t.Fatalf("chunk %d behind the cursor was compared again after the restart", chunk)
		}
	}
	for chunk := uint64(0); chunk < 300; chunk++ {
		if !v.durable[chunk] {
			t.Fatalf("chunk %d not known at the end of the pass", chunk)
		}
	}
	if err := q.Admit(); err != nil {
		t.Fatalf("a finished pass refuses: %v", err)
	}
}

// While the pass runs, a request that needs every hash known is refused at
// once with the pass's progress.
func TestUpgradePassRefusesWithProgress(t *testing.T) {
	dir := t.TempDir()
	v := newPassVolume()
	p, err := newUpgradePass(dir, 7, 100, v, v.compare)
	if err != nil {
		t.Fatal(err)
	}
	p.persistEvery = 10
	ctx, cancel := context.WithCancel(context.Background())
	p.compare = func(c context.Context, chunk uint64) (bool, error) {
		if chunk == 35 {
			cancel()
			return false, c.Err()
		}
		return v.compare(c, chunk)
	}
	_ = p.Run(ctx)
	var refused *ErrUpgradePassInProgress
	if err := p.Admit(); !errors.As(err, &refused) {
		t.Fatalf("a running pass answered %v", err)
	}
	if refused.Total != 100 || refused.Cursor != 30 || refused.Compared != 30 {
		t.Fatalf("progress %+v, want 30 of 100 at cursor 30", refused)
	}
}

// A page rebuilt after damage moves the cursor back to its first chunk,
// persisted, and the pass compares those chunks again.
func TestUpgradePassRewindAfterARebuiltPage(t *testing.T) {
	dir := t.TempDir()
	v := newPassVolume()
	p, err := newUpgradePass(dir, 7, 100, v, v.compare)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	// The page holding chunks 40..59 is rebuilt: they are unknown again.
	v.mu.Lock()
	for c := uint64(40); c < 60; c++ {
		delete(v.known, c)
		delete(v.durable, c)
	}
	v.mu.Unlock()
	if err := p.Rewind(40); err != nil {
		t.Fatal(err)
	}
	if c, _ := readUpgradePassCursor(dir, 7); c.Next != 40 {
		t.Fatalf("rewound cursor not persisted: %d", c.Next)
	}
	if err := p.Admit(); err == nil {
		t.Fatal("a rewound pass admits a cut")
	}
	if err := p.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	for c := uint64(40); c < 60; c++ {
		if !v.durable[c] {
			t.Fatalf("rebuilt chunk %d not compared again", c)
		}
	}
	if err := p.Admit(); err != nil {
		t.Fatal(err)
	}
}

// A waiting request lifts the pause: the pass runs at full rate.
func TestUpgradePassHurry(t *testing.T) {
	v := newPassVolume()
	p, err := newUpgradePass(t.TempDir(), 7, 50, v, v.compare)
	if err != nil {
		t.Fatal(err)
	}
	p.interval = time.Hour
	release := p.Hurry()
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := p.Run(ctx); err != nil {
		t.Fatalf("a hurried pass did not finish: %v", err)
	}
}
