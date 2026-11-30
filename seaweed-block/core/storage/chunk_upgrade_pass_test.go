package storage

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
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
	for _, want := range []string{"in_progress", "upgrade_compare", "compared 30 of 100", "kept: true"} {
		if !strings.Contains(refused.Error(), want) {
			t.Fatalf("refusal %q lacks %q", refused.Error(), want)
		}
	}
}

// A page found damaged at open is rebuilt and the pass rewound to its first
// chunk, persisted, before Run; the pass compares those chunks again.
func TestUpgradePassRewindAtOpenAfterARebuiltPage(t *testing.T) {
	dir := t.TempDir()
	v := newPassVolume()
	q := reopenAfterDamage(t, dir, v, 40, 60)
	if err := q.Rewind(40); err != nil {
		t.Fatal(err)
	}
	if c, _ := readUpgradePassCursor(dir, 7); c.Next != 40 {
		t.Fatalf("rewound cursor not persisted: %d", c.Next)
	}
	if err := q.Admit(); err == nil {
		t.Fatal("a rewound pass admits a cut")
	}
	if err := q.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	for c := uint64(40); c < 60; c++ {
		if !v.durable[c] {
			t.Fatalf("rebuilt chunk %d not compared again", c)
		}
	}
	if err := q.Admit(); err != nil {
		t.Fatal(err)
	}
}

// The pause is the rate limit: without a waiting request the pass waits
// after a chunk; a waiting request lifts it; a released one restores it.
func TestUpgradePassPauseAndHurry(t *testing.T) {
	run := func(hurry, release bool) (error, int) {
		v := newPassVolume()
		p, err := newUpgradePass(t.TempDir(), 7, 50, v, v.compare)
		if err != nil {
			t.Fatal(err)
		}
		p.interval = time.Hour
		if hurry {
			done := p.Hurry()
			if release {
				done()
			} else {
				defer done()
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		err = p.Run(ctx)
		return err, len(v.compares)
	}
	if err, n := run(false, false); !errors.Is(err, context.DeadlineExceeded) || n != 1 {
		t.Fatalf("an unhurried pass did not pause after one chunk: %v, %d compared", err, n)
	}
	if err, n := run(true, false); err != nil || n != 50 {
		t.Fatalf("a hurried pass did not run at full rate: %v, %d compared", err, n)
	}
	if err, n := run(true, true); !errors.Is(err, context.DeadlineExceeded) || n != 1 {
		t.Fatalf("a released hurry still lifts the pause: %v, %d compared", err, n)
	}
}

// reopenAfterDamage finishes a pass, crashes, marks [from, to) lost (the page
// found damaged at open and rebuilt), and opens a new pass on dir.
func reopenAfterDamage(t *testing.T, dir string, v *passVolume, from, to uint64) *upgradePass {
	t.Helper()
	p, err := newUpgradePass(dir, 7, 100, v, v.compare)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	v.crash()
	for c := from; c < to; c++ {
		delete(v.known, c)
		delete(v.durable, c)
	}
	q, err := newUpgradePass(dir, 7, 100, v, v.compare)
	if err != nil {
		t.Fatal(err)
	}
	return q
}

func blockedDir(t *testing.T) string {
	t.Helper()
	f := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(f, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	return f
}

// A Rewind whose cursor write fails latches the pass: admission stays
// closed, Run and a second rewind are refused and write no page; a reopen
// rewinds again and the pass compares the rebuilt chunks.
func TestUpgradePassFailedRewindLatchesUntilReopen(t *testing.T) {
	dir := t.TempDir()
	v := newPassVolume()
	q := reopenAfterDamage(t, dir, v, 20, 40)
	q.dir = blockedDir(t)
	if err := q.Rewind(20); err == nil {
		t.Fatal("the control needs a failed cursor write")
	}
	q.dir = dir
	if err := q.Admit(); err == nil {
		t.Fatal("a pass whose rewind failed admits a cut")
	}
	if err := q.Rewind(60); err == nil {
		t.Fatal("a latched pass took another rewind")
	}
	wrote := false
	v.failWrite = func(uint64) error { wrote = true; return nil }
	if err := q.Run(context.Background()); err == nil || wrote {
		t.Fatalf("a latched pass ran (%v) or wrote a page (%v)", err, wrote)
	}
	v.failWrite = nil
	if c, _ := readUpgradePassCursor(dir, 7); c.Next != 100 {
		t.Fatalf("a latched pass moved the cursor to %d", c.Next)
	}
	r, err := newUpgradePass(dir, 7, 100, v, v.compare)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Rewind(20); err != nil {
		t.Fatal(err)
	}
	if err := r.Rewind(60); err != nil {
		t.Fatal(err)
	}
	if c, _ := readUpgradePassCursor(dir, 7); c.Next != 20 {
		t.Fatalf("cursor %d after the rewinds to 20 and 60", c.Next)
	}
	if err := r.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	for c := uint64(20); c < 40; c++ {
		if !v.durable[c] {
			t.Fatalf("rebuilt chunk %d not compared", c)
		}
	}
}

// Rewinds happen at open: once Run has started, a rewind is refused (also
// while a page write is in flight), and so is a second walker.
func TestUpgradePassRewindOnlyBeforeRun(t *testing.T) {
	v := newPassVolume()
	w := &parkedPages{inner: v, parked: make(chan struct{}), resume: make(chan struct{})}
	p, err := newUpgradePass(t.TempDir(), 7, 100, w, v.compare)
	if err != nil {
		t.Fatal(err)
	}
	p.persistEvery = 80
	var release sync.Once
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	runDone := make(chan error, 1)
	go func() { runDone <- p.Run(ctx) }()
	t.Cleanup(func() {
		release.Do(func() { close(w.resume) })
		cancel()
		<-runDone
	})
	select {
	case <-w.parked:
	case <-time.After(10 * time.Second):
		t.Fatal("the page write never started")
	}
	if err := p.Rewind(20); !errors.Is(err, ErrUpgradePassStarted) {
		t.Fatalf("a rewind during a page write answered %v", err)
	}
	if err := p.Run(context.Background()); !errors.Is(err, ErrUpgradePassRunning) {
		t.Fatalf("a second walker answered %v", err)
	}
	release.Do(func() { close(w.resume) })
	var runErr error
	select {
	case runErr = <-runDone:
		runDone <- runErr
	case <-time.After(20 * time.Second):
		t.Fatal("the walker did not finish")
	}
	if runErr != nil {
		t.Fatal(runErr)
	}
	if err := p.Rewind(20); !errors.Is(err, ErrUpgradePassStarted) {
		t.Fatalf("a rewind after the pass answered %v", err)
	}
}

// Work counted but not yet persisted survives a cancel or a failed write on
// the same instance; chunks already known add nothing.
func TestUpgradePassKeepsItsCountAcrossRuns(t *testing.T) {
	for _, stop := range []string{"cancel", "write"} {
		t.Run(stop, func(t *testing.T) {
			dir := t.TempDir()
			v := newPassVolume()
			for c := uint64(90); c < 100; c++ {
				v.known[c] = true // already known: no work
			}
			p, err := newUpgradePass(dir, 7, 100, v, v.compare)
			if err != nil {
				t.Fatal(err)
			}
			p.persistEvery = 64
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if stop == "cancel" {
				p.compare = func(c context.Context, chunk uint64) (bool, error) {
					if chunk == 20 {
						cancel()
						return false, c.Err()
					}
					return v.compare(c, chunk)
				}
			} else {
				v.failWrite = func(uint64) error { return errors.New("page write fails") }
			}
			if err := p.Run(ctx); err == nil {
				t.Fatal("the first run did not stop")
			}
			p.compare, v.failWrite = v.compare, nil
			if err := p.Run(context.Background()); err != nil {
				t.Fatal(err)
			}
			c, _ := readUpgradePassCursor(dir, 7)
			if c.Next != 100 || c.Compared != 90 {
				t.Fatalf("persisted %+v, want cursor 100 and 90 compared", c)
			}
		})
	}
}

// pagedVolume is a record of pages of passPage chunks: a write-through below
// end writes every page that holds a chunk below end, whole, as memory says;
// a damaged page is lost on disk until it is rewritten.
const passPage = 10

type pagedVolume struct {
	known, durable, damaged map[uint64]bool
	failPages               bool
}

func (v *pagedVolume) WriteThrough(end uint64) error {
	if v.failPages {
		return errors.New("page write fails")
	}
	for pg := uint64(0); pg*passPage < end; pg++ {
		for c := pg * passPage; c < (pg+1)*passPage; c++ {
			v.durable[c], v.damaged[c] = v.known[c], false
		}
	}
	return nil
}

func (v *pagedVolume) compare(_ context.Context, c uint64) (bool, error) {
	if v.known[c] {
		return false, nil
	}
	v.known[c] = true
	return true, nil
}

// The cursor rule under random interleavings of partial walks, page damage,
// failed page and cursor writes, and crashes with reopen. A page damaged
// while the process lives is rewritten from memory, or left damaged; a page
// found damaged at open is rebuilt (unknown) and the pass rewound before Run,
// the rebuilt page written only if the rewind succeeded. After every step:
// every chunk behind the persisted cursor is compared and written, or its page
// is still damaged on disk.
func TestUpgradePassCursorRuleUnderInterleavings(t *testing.T) {
	const chunks = 60
	for seed := int64(1); seed <= 80; seed++ {
		rng := rand.New(rand.NewSource(seed))
		dir := t.TempDir()
		blocked := blockedDir(t)
		v := &pagedVolume{known: map[uint64]bool{}, durable: map[uint64]bool{}, damaged: map[uint64]bool{}}
		every := uint64(1 + rng.Intn(8))
		var trace []string
		latched := false
		open := func() *upgradePass {
			latched = false
			for c := uint64(0); c < chunks; c++ {
				v.known[c] = v.durable[c]
			}
			p, err := newUpgradePass(dir, 7, chunks, v, v.compare)
			if err != nil {
				t.Fatal(err)
			}
			p.persistEvery = every
			for pg := uint64(0); pg < chunks/passPage; pg++ {
				if !v.damaged[pg*passPage] {
					continue
				}
				fail := rng.Intn(3) == 0
				if fail {
					p.dir = blocked
				}
				err := p.Rewind(pg * passPage)
				p.dir = dir
				if err != nil {
					latched = true // the open fails: the volume does not serve
				}
				if err == nil {
					for c := pg * passPage; c < (pg+1)*passPage; c++ {
						v.damaged[c] = false // the rebuilt page (unknown) is written
					}
				}
				trace = append(trace, fmt.Sprintf("open-rewind%d ok=%v", pg, err == nil))
			}
			return p
		}
		p := open()
		for op := 0; op < 40; op++ {
			switch rng.Intn(6) {
			case 0, 1: // a partial walk; its page or cursor writes may fail
				n, walked := rng.Intn(15)+1, 0
				ctx, cancel := context.WithCancel(context.Background())
				p.compare = func(c context.Context, ch uint64) (bool, error) {
					if walked == n {
						cancel()
						return false, c.Err()
					}
					walked++
					return v.compare(c, ch)
				}
				failPages, failCursor := rng.Intn(4) == 0, rng.Intn(4) == 0
				v.failPages = failPages
				if failCursor {
					p.dir = blocked
				}
				_ = p.Run(ctx)
				cancel()
				p.dir, v.failPages = dir, false
				trace = append(trace, fmt.Sprintf("walk%d pf=%v cf=%v", n, failPages, failCursor))
			case 2: // a page is damaged on disk while the process lives
				pg := uint64(rng.Intn(chunks / passPage))
				for c := pg * passPage; c < (pg+1)*passPage; c++ {
					v.durable[c], v.damaged[c] = false, true
				}
				if !latched && rng.Intn(2) == 0 { // found while serving: rewritten from memory, no cursor change
					for c := pg * passPage; c < (pg+1)*passPage; c++ {
						v.durable[c], v.damaged[c] = v.known[c], false
					}
					trace = append(trace, fmt.Sprintf("damage%d rewritten", pg))
				} else {
					trace = append(trace, fmt.Sprintf("damage%d", pg))
				}
			case 3, 4: // crash and reopen
				p = open()
				trace = append(trace, "crash")
			case 5:
				p.compare = v.compare
				_ = p.Run(context.Background())
				trace = append(trace, "run")
			}
			c, err := readUpgradePassCursor(dir, 7)
			if err != nil {
				t.Fatal(err)
			}
			for ch := uint64(0); ch < c.Next; ch++ {
				if !v.durable[ch] && !v.damaged[ch] {
					t.Fatalf("seed %d: chunk %d behind the persisted cursor %d is neither written nor damaged; trace %v", seed, ch, c.Next, trace)
				}
			}
		}
	}
}

// parkedPages parks the first write-through until released.
type parkedPages struct {
	inner          upgradePassPages
	parked, resume chan struct{}
	once           sync.Once
}

func (w *parkedPages) WriteThrough(end uint64) error {
	first := false
	w.once.Do(func() { first = true })
	if first {
		close(w.parked)
		<-w.resume
	}
	return w.inner.WriteThrough(end)
}
