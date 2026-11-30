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
	if err := p.Rewind(40, nil); err != nil {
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

// A Rewind whose cursor write fails still closes admission: the rebuilt
// chunks are unknown whatever the disk says.
func TestUpgradePassFailedRewindKeepsAdmissionClosed(t *testing.T) {
	dir := t.TempDir()
	v := newPassVolume()
	p, err := newUpgradePass(dir, 7, 100, v, v.compare)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	blocked := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blocked, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	p.dir = blocked // the cursor write fails
	if err := p.Rewind(40, nil); err == nil {
		t.Fatal("the control needs a failed cursor write")
	}
	if err := p.Admit(); err == nil {
		t.Fatal("a pass whose rewind failed admits a cut")
	}
}

// One walker at a time; a rewind during a compare is not overrun by it.
func TestUpgradePassOneRunAndRewindDuringACompare(t *testing.T) {
	v := newPassVolume()
	p, err := newUpgradePass(t.TempDir(), 7, 100, v, v.compare)
	if err != nil {
		t.Fatal(err)
	}
	parked, resume := make(chan struct{}), make(chan struct{})
	var once, release sync.Once
	p.compare = func(c context.Context, chunk uint64) (bool, error) {
		if chunk == 80 {
			first := false
			once.Do(func() { first = true })
			if first {
				close(parked)
				select {
				case <-resume:
				case <-c.Done():
					return false, c.Err()
				}
			}
		}
		return v.compare(c, chunk)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	t.Cleanup(func() { // never leave the walker parked
		release.Do(func() { close(resume) })
		cancel()
		<-done
	})
	select {
	case <-parked:
	case <-time.After(10 * time.Second):
		t.Fatal("the walker never reached chunk 80")
	}
	if err := p.Run(context.Background()); !errors.Is(err, ErrUpgradePassRunning) {
		t.Fatalf("a second walker ran beside the first: %v", err)
	}
	v.mu.Lock()
	for c := uint64(20); c < 40; c++ {
		delete(v.known, c)
		delete(v.durable, c)
	}
	v.mu.Unlock()
	if err := p.Rewind(20, nil); err != nil {
		t.Fatal(err)
	}
	release.Do(func() { close(resume) })
	var runErr error
	select {
	case runErr = <-done:
		done <- runErr // for the cleanup's join
	case <-time.After(20 * time.Second):
		t.Fatal("the walker did not finish")
	}
	if runErr != nil {
		t.Fatal(runErr)
	}
	for c := uint64(20); c < 40; c++ {
		if !v.durable[c] {
			t.Fatalf("rebuilt chunk %d skipped: the walker overran the rewind", c)
		}
	}
}

// A failed rewind's position is kept by a later one: finished, a rewind to 20
// fails to write, a rewind to 60 succeeds; a reopen must start at or before 20.
func TestUpgradePassAFailedRewindIsKeptByTheNext(t *testing.T) {
	dir := t.TempDir()
	v := newPassVolume()
	p, err := newUpgradePass(dir, 7, 100, v, v.compare)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	blocked := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blocked, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	p.dir = blocked
	if err := p.Rewind(20, nil); err == nil {
		t.Fatal("the control needs a failed cursor write")
	}
	p.dir = dir
	if err := p.Rewind(60, nil); err != nil {
		t.Fatal(err)
	}
	c, err := readUpgradePassCursor(dir, 7)
	if err != nil {
		t.Fatal(err)
	}
	if c.Next > 20 {
		t.Fatalf("persisted cursor %d skips the chunks of the failed rewind to 20", c.Next)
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

// The cursor rule under random interleavings of partial walks, page damage
// and rewinds, failed page and cursor writes, and crashes with reopen: every
// chunk behind the persisted cursor is compared and written, or its page is
// still damaged on disk.
func TestUpgradePassCursorRuleUnderInterleavings(t *testing.T) {
	const chunks = 60
	for seed := int64(1); seed <= 80; seed++ {
		rng := rand.New(rand.NewSource(seed))
		dir := t.TempDir()
		blocked := filepath.Join(t.TempDir(), "not-a-dir")
		if err := os.WriteFile(blocked, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		v := &pagedVolume{known: map[uint64]bool{}, durable: map[uint64]bool{}, damaged: map[uint64]bool{}}
		every := uint64(1 + rng.Intn(8))
		open := func() *upgradePass {
			p, err := newUpgradePass(dir, 7, chunks, v, v.compare)
			if err != nil {
				t.Fatal(err)
			}
			p.persistEvery = every
			return p
		}
		p := open()
		var trace []string
		for op := 0; op < 40; op++ {
			switch k := rng.Intn(6); k {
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
				failPages := rng.Intn(4) == 0
				v.failPages = failPages
				failCursor := rng.Intn(4) == 0
				if failCursor {
					p.dir = blocked
				}
				_ = p.Run(ctx)
				cancel()
				p.dir, v.failPages = dir, false
				trace = append(trace, fmt.Sprintf("walk%d pf=%v cf=%v", n, failPages, failCursor))
			case 2, 3: // a page is damaged; the rebuild rewinds, then writes the page only on success
				pg := uint64(rng.Intn(chunks / passPage))
				for c := pg * passPage; c < (pg+1)*passPage; c++ {
					v.durable[c], v.damaged[c] = false, true // the page is lost on disk
				}
				fail := rng.Intn(3) == 0
				if fail {
					p.dir = blocked
				}
				err := p.Rewind(pg*passPage, func() {
					for c := pg * passPage; c < (pg+1)*passPage; c++ {
						v.known[c] = false // rebuilt in memory: unknown
					}
				})
				p.dir = dir
				if err == nil {
					for c := pg * passPage; c < (pg+1)*passPage; c++ {
						v.durable[c], v.damaged[c] = false, false // the rebuilt page: all unknown
					}
				}
				trace = append(trace, fmt.Sprintf("damage%d rewind-ok=%v", pg, err == nil))
			case 4: // crash and reopen; a damaged page found again is rebuilt
				for c := range v.known {
					v.known[c] = v.durable[c]
				}
				p = open()
				for pg := uint64(0); pg < chunks/passPage; pg++ {
					if v.damaged[pg*passPage] {
						if err := p.Rewind(pg*passPage, nil); err == nil {
							for c := pg * passPage; c < (pg+1)*passPage; c++ {
								v.damaged[c] = false
							}
						}
					}
				}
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

// The witness of the review: a failed rewind to 20, a walk through 20..29
// without a write-through, then a rewind to 60: the cursor written is not past
// the written-through position.
func TestUpgradePassRewindWritesNoCursorPastTheWrittenPages(t *testing.T) {
	dir := t.TempDir()
	v := newPassVolume()
	p, err := newUpgradePass(dir, 7, 100, v, v.compare)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	blocked := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blocked, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for c := uint64(20); c < 40; c++ {
		delete(v.known, c)
		delete(v.durable, c)
	}
	p.dir = blocked
	if err := p.Rewind(20, nil); err == nil {
		t.Fatal("the control needs a failed cursor write")
	}
	p.dir = dir
	p.persistEvery = 1000 // no write-through during the walk
	ctx, cancel := context.WithCancel(context.Background())
	p.compare = func(c context.Context, ch uint64) (bool, error) {
		if ch == 30 {
			cancel()
			return false, c.Err()
		}
		return v.compare(c, ch)
	}
	_ = p.Run(ctx)
	if err := p.Rewind(60, nil); err != nil {
		t.Fatal(err)
	}
	c, err := readUpgradePassCursor(dir, 7)
	if err != nil {
		t.Fatal(err)
	}
	if c.Next > 20 {
		t.Fatalf("cursor %d published past chunks compared but not written (20..29)", c.Next)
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

// A rewind waits for a page write in flight, then its lower cursor wins: no
// page write can be in flight while a rewind is unpublished.
func TestUpgradePassRewindWaitsForAPageWriteInFlight(t *testing.T) {
	dir := t.TempDir()
	v := newPassVolume()
	w := &parkedPages{inner: v, parked: make(chan struct{}), resume: make(chan struct{})}
	p, err := newUpgradePass(dir, 7, 100, w, v.compare)
	if err != nil {
		t.Fatal(err)
	}
	p.persistEvery = 80
	var release sync.Once
	runDone := make(chan error, 1)
	go func() { runDone <- p.Run(context.Background()) }()
	t.Cleanup(func() {
		release.Do(func() { close(w.resume) })
		<-runDone
	})
	select {
	case <-w.parked:
	case <-time.After(10 * time.Second):
		t.Fatal("the page write never started")
	}
	rewound := make(chan error, 1)
	go func() { rewound <- p.Rewind(20, nil) }()
	select {
	case err := <-rewound:
		t.Fatalf("Rewind returned (%v) while a page write was in flight", err)
	case <-time.After(300 * time.Millisecond):
	}
	release.Do(func() { close(w.resume) })
	select {
	case err := <-rewound:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Rewind never returned")
	}
	if c, _ := readUpgradePassCursor(dir, 7); c.Next > 20 {
		t.Fatalf("persisted cursor %d after the rewind to 20", c.Next)
	}
}
