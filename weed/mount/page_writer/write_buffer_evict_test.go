package page_writer

import (
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

const evictTestChunk = 1024

// setFor has v at d for the test.
func setFor(t *testing.T, v *time.Duration, d time.Duration) {
	was := *v
	*v = d
	t.Cleanup(func() { *v = was })
}

// reserveInBackground reserves one chunk and closes the channel it returns once
// that is done.
func reserveInBackground(acc *WriteBufferAccountant) chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		acc.Reserve(evictTestChunk)
	}()
	return done
}

func reservedWithin(done chan struct{}, d time.Duration) bool {
	select {
	case <-done:
		return true
	case <-time.After(d):
		return false
	}
}

// evictions counts the calls of an evictor. It finds nothing idle, and seals a
// chunk in use, whose upload is done at once.
type evictions struct {
	acc         *WriteBufferAccountant
	idle, inUse atomic.Int32
}

func countEvictions(acc *WriteBufferAccountant) *evictions {
	e := &evictions{acc: acc}
	acc.SetEvictor(func(inUse bool) bool {
		if !inUse {
			e.idle.Add(1)
			return false
		}
		e.inUse.Add(1)
		go acc.ReleaseSealed(evictTestChunk, acc.Sealed(evictTestChunk))
		return true
	})
	return e
}

// A full budget frees itself while enough chunks upload for all who wait: none is
// sealed early, idle or not.
func TestWriteBufferAccountant_WaitsForSealedChunks(t *testing.T) {
	acc := NewWriteBufferAccountant(4 * evictTestChunk)
	e := countEvictions(acc)
	for range 4 {
		acc.Reserve(evictTestChunk)
	}
	var round int
	for range 3 {
		round = acc.Sealed(evictTestChunk) // uploading
	}
	var waiters []chan struct{}
	for range 3 {
		waiters = append(waiters, reserveInBackground(acc))
	}
	time.Sleep(hardThrottleDelay + 10*evictIdle)
	if n := e.idle.Load() + e.inUse.Load(); n != 0 {
		t.Fatalf("the evictor ran %d times", n)
	}
	for i, done := range waiters {
		select {
		case <-done:
			t.Fatalf("Reserve %d returned over the cap", i)
		default:
		}
	}
	for range 3 {
		acc.ReleaseSealed(evictTestChunk, round)
	}
	for i, done := range waiters {
		if !reservedWithin(done, 2*time.Second) {
			t.Fatalf("writer %d still waits", i)
		}
	}
}

// More is waited for than uploads: whatever is idle is sealed for it, all at once,
// whether several writers wait or a single one.
func TestWriteBufferAccountant_SealsAllThatIsIdle(t *testing.T) {
	const idleChunks = 400
	for _, writers := range []int64{1, 2} {
		acc := NewWriteBufferAccountant((idleChunks + 4) * evictTestChunk)
		var idle atomic.Int32
		idle.Store(idleChunks)
		acc.SetEvictor(func(inUse bool) bool {
			if inUse {
				t.Error("asked for a chunk in use with uploads under way")
				return false
			}
			if idle.Load() == 0 {
				return false
			}
			idle.Add(-1)
			acc.Sealed(evictTestChunk)
			return true
		})
		acc.Reserve((idleChunks + 4) * evictTestChunk)
		round := acc.Sealed(evictTestChunk) // uploading

		start := time.Now()
		var waiters sync.WaitGroup
		for range writers {
			waiters.Go(func() { acc.Reserve(2 / writers * evictTestChunk) })
		}
		done := make(chan struct{})
		go func() {
			waiters.Wait()
			close(done)
		}()
		// With a wait after each chunk it would take twice as long.
		for end := start.Add(hardThrottleDelay + idleChunks*evictIdle/4); idle.Load() > 0 && time.Now().Before(end); {
			time.Sleep(time.Millisecond)
		}
		if n := idle.Load(); n != 0 {
			t.Errorf("%d writers: %d idle chunks are left", writers, n)
		}
		for range 2 {
			acc.ReleaseSealed(evictTestChunk, round)
		}
		if !reservedWithin(done, 2*time.Second) {
			t.Fatalf("%d writers: one still waits", writers)
		}
	}
}

// More is waited for than uploads, and every other chunk is in use. They are left
// alone, but looked at again now and then: not each time one of the writers wakes up.
func TestWriteBufferAccountant_LooksForIdleChunksNowAndThen(t *testing.T) {
	acc := NewWriteBufferAccountant(4 * evictTestChunk)
	e := countEvictions(acc)
	acc.Reserve(4 * evictTestChunk)
	round := acc.Sealed(evictTestChunk) // uploading
	var waiters []chan struct{}
	for range 3 {
		waiters = append(waiters, reserveInBackground(acc))
	}
	time.Sleep(2 * hardThrottleDelay)
	from, before := time.Now(), e.idle.Load()
	time.Sleep(20 * evictIdle)
	if n, most := e.idle.Load()-before, int32(time.Since(from)/(evictIdle/2))+2; n < 2 || n > most {
		t.Errorf("looked for idle chunks %d times, want 2 to %d", n, most)
	}
	if n := e.inUse.Load(); n != 0 {
		t.Errorf("%d chunks in use were sealed", n)
	}
	acc.ReleaseSealed(evictTestChunk, round)
	acc.Release(2 * evictTestChunk)
	for i, done := range waiters {
		if !reservedWithin(done, 2*time.Second) {
			t.Fatalf("writer %d still waits", i)
		}
	}
}

// However many wait, one timer lets them look again: with one for each of them,
// every one of which wakes all, they would do little else.
func TestWriteBufferAccountant_WaitersShareATimer(t *testing.T) {
	const writers = 100
	acc := NewWriteBufferAccountant(4 * evictTestChunk)
	countEvictions(acc)
	acc.Reserve(4 * evictTestChunk)
	round := acc.Sealed(evictTestChunk) // uploading
	var waiters []chan struct{}
	for range writers {
		waiters = append(waiters, reserveInBackground(acc))
	}
	time.Sleep(2 * hardThrottleDelay)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	from := time.Now()
	time.Sleep(20 * evictIdle)
	turns := uint64(time.Since(from)/(evictIdle/2)) + 2
	runtime.ReadMemStats(&after)
	// A timer takes a few allocations, and nothing else here takes any.
	if n := after.Mallocs - before.Mallocs; n > 10*turns {
		t.Errorf("%d allocations while %d writers could look again %d times", n, writers, turns)
	}
	acc.ReleaseSealed(evictTestChunk, round)
	acc.Release(3 * evictTestChunk)
	for i, done := range waiters {
		acc.Release(evictTestChunk)
		if !reservedWithin(done, 2*time.Second) {
			t.Fatalf("writer %d still waits", i)
		}
	}
}

// With nothing uploading no slot is on its way: a chunk has to be sealed at
// once, also one that is in use, or writers that never fill one wait forever.
func TestWriteBufferAccountant_EvictsWhenNothingIsSealed(t *testing.T) {
	acc := NewWriteBufferAccountant(2 * evictTestChunk)
	e := countEvictions(acc)
	acc.Reserve(evictTestChunk)
	acc.Reserve(evictTestChunk)
	if !reservedWithin(reserveInBackground(acc), 2*time.Second) {
		t.Fatal("Reserve blocked with nothing sealed")
	}
	if n := e.inUse.Load(); n != 1 {
		t.Fatalf("%d chunks sealed for one writer", n)
	}
}

// Another writer seals a chunk while the evictor looks for an idle one. Its slot is
// on its way then, and the chunks in use stay whole.
func TestWriteBufferAccountant_LeavesChunksInUseOnceOthersUpload(t *testing.T) {
	acc := NewWriteBufferAccountant(2 * evictTestChunk)
	var once sync.Once
	var inUseSealed atomic.Int32
	sealed := make(chan int, 1)
	acc.SetEvictor(func(inUse bool) bool {
		if inUse {
			inUseSealed.Add(1)
			go acc.ReleaseSealed(evictTestChunk, acc.Sealed(evictTestChunk))
			return true
		}
		once.Do(func() { sealed <- acc.Sealed(evictTestChunk) })
		return false
	})
	acc.Reserve(evictTestChunk)
	acc.Reserve(evictTestChunk)
	done := reserveInBackground(acc)
	round := <-sealed
	if reservedWithin(done, 10*evictIdle) {
		t.Error("Reserve returned before the upload gave its slot back")
	}
	acc.ReleaseSealed(evictTestChunk, round)
	if !reservedWithin(done, 2*time.Second) {
		t.Fatal("Reserve did not return after the upload gave its slot back")
	}
	if n := inUseSealed.Load(); n != 0 {
		t.Errorf("%d chunks in use were sealed", n)
	}
}

// Every chunk is uploading: there is nothing to look for, however many wait.
func TestWriteBufferAccountant_NothingToEvictWhenAllIsSealed(t *testing.T) {
	acc := NewWriteBufferAccountant(2 * evictTestChunk)
	e := countEvictions(acc)
	var round int
	for range 2 {
		acc.Reserve(evictTestChunk)
		round = acc.Sealed(evictTestChunk)
	}
	done := reserveInBackground(acc)
	time.Sleep(hardThrottleDelay + 10*evictIdle)
	if n := e.idle.Load() + e.inUse.Load(); n != 0 {
		t.Errorf("the evictor ran %d times", n)
	}
	acc.ReleaseSealed(evictTestChunk, round)
	if !reservedWithin(done, 2*time.Second) {
		t.Fatal("Reserve did not return after the upload gave its slot back")
	}
}

// Idle chunks are sealed one after the other for writers that wait. Once nobody
// waits any more, a writer that comes later starts anew: the chunk that uploads
// is enough for it.
func TestWriteBufferAccountant_LeavesIdleChunksToALaterWriter(t *testing.T) {
	acc := NewWriteBufferAccountant(3 * evictTestChunk)
	var sealed atomic.Int32
	acc.SetEvictor(func(bool) bool {
		sealed.Add(1)
		acc.ReleaseSealed(evictTestChunk, acc.Sealed(evictTestChunk))
		return true
	})
	for range 4 {
		acc.Reserve(evictTestChunk) // the last one has an idle chunk sealed
	}
	if n := sealed.Load(); n != 1 {
		t.Fatalf("%d chunks sealed for one writer", n)
	}
	round := acc.Sealed(evictTestChunk) // uploading
	done := reserveInBackground(acc)
	time.Sleep(hardThrottleDelay + 10*evictIdle)
	if n := sealed.Load(); n != 1 {
		t.Errorf("%d more chunks sealed for a writer that an upload is enough for", n-1)
	}
	acc.ReleaseSealed(evictTestChunk, round)
	if !reservedWithin(done, 2*time.Second) {
		t.Fatal("the later writer still waits")
	}
}

// An upload that hangs does not hold up the writers of other files for good, also
// when every other chunk stays in use. Only the first of them waits to see it.
func TestWriteBufferAccountant_EvictsPastAnUploadThatHangs(t *testing.T) {
	setFor(t, &evictStall, 600*time.Millisecond)
	acc := NewWriteBufferAccountant(3 * evictTestChunk)
	e := countEvictions(acc)
	for range 3 {
		acc.Reserve(evictTestChunk)
	}
	hangs := acc.Sealed(evictTestChunk)

	start := time.Now()
	if !reservedWithin(reserveInBackground(acc), 5*time.Second) {
		t.Fatal("Reserve waits for the upload that hangs")
	}
	first := time.Since(start)
	if first < evictStall {
		t.Errorf("a chunk in use was sealed after %v", first)
	}
	for range 5 {
		if !reservedWithin(reserveInBackground(acc), 5*time.Second) {
			t.Fatal("Reserve waits for the upload that hangs")
		}
	}
	if more := time.Since(start) - first; more >= evictStall {
		t.Errorf("5 more chunks took %v", more)
	}
	if n := e.inUse.Load(); n != 6 {
		t.Errorf("%d chunks sealed for 6 writes", n)
	}

	acc.ReleaseSealed(evictTestChunk, hangs)
	acc.mu.Lock()
	defer acc.mu.Unlock()
	if acc.due != acc.sealed {
		t.Errorf("%d bytes are due from %d that upload", acc.due, acc.sealed)
	}
}

// Uploads give their bytes back all the time, but to others. However long a writer
// has no luck, no chunk in use is sealed for it.
func TestWriteBufferAccountant_SealsNothingInUseWhileUploadsEnd(t *testing.T) {
	setFor(t, &evictStall, 300*time.Millisecond)
	acc := NewWriteBufferAccountant(4 * evictTestChunk)
	e := countEvictions(acc)
	for range 4 {
		acc.Reserve(evictTestChunk)
	}
	acc.Sealed(evictTestChunk)
	round := acc.Sealed(evictTestChunk)
	done := make(chan struct{})
	go func() {
		defer close(done)
		acc.Reserve(2 * evictTestChunk)
	}()
	for start := time.Now(); time.Since(start) < 3*evictStall; {
		acc.ReleaseSealed(evictTestChunk, round)
		acc.Reserve(evictTestChunk)
		round = acc.Sealed(evictTestChunk)
	}
	if n := e.inUse.Load(); n != 0 {
		t.Errorf("%d chunks in use were sealed", n)
	}
	for range 2 {
		acc.ReleaseSealed(evictTestChunk, round)
	}
	if !reservedWithin(done, 2*time.Second) {
		t.Fatal("the writer still waits")
	}
}

// A chunk counts as idle by when it was last used. The time its last write came
// with is no measure: that write may have waited for the chunk.
func TestEvictOneWritableChunk_LeavesAChunkInUse(t *testing.T) {
	setFor(t, &evictIdle, 200*time.Millisecond)
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(1), 1024, func(io.Reader, int64, int64, int64, func()) {}, 16, t.TempDir(), nil)
	defer up.Shutdown()
	long := time.Now().Add(-time.Minute).UnixNano()
	for off := int64(0); off < 2*1024; off += 1024 {
		if _, err := up.SaveDataAt(make([]byte, 100), off, true, long); err != nil {
			t.Fatal(err)
		}
	}
	if up.EvictOneWritableChunk(false) {
		t.Fatal("sealed a chunk that was written just now")
	}
	time.Sleep(evictIdle)
	if _, err := up.SaveDataAt(make([]byte, 100), 100, true, long); err != nil {
		t.Fatal(err)
	}
	if !up.EvictOneWritableChunk(false) {
		t.Fatal("no idle chunk found")
	}
	up.chunksLock.Lock()
	_, inUse := up.writableChunks[0]
	_, idle := up.writableChunks[1]
	up.chunksLock.Unlock()
	if !inUse || idle {
		t.Fatalf("chunk 0, in use, is still writable: %v, chunk 1, idle: %v", inUse, idle)
	}
	if up.EvictOneWritableChunk(false) {
		t.Fatal("sealed the chunk in use")
	}
	if !up.EvictOneWritableChunk(true) {
		t.Fatal("the chunk in use was not sealed when asked for")
	}
}

// Files written from start to end, a budget they fill, and uploads slower than
// the writes. Every chunk is written whole, so an upload of less is of a chunk
// the evictor sealed early. The writers pause between two pieces, as WRITEs
// arrive from a kernel, so mostly each has a chunk half written.
func TestWriteBufferCap_SequentialWritersStoreWholeChunks(t *testing.T) {
	const (
		chunkSize = 64 * 1024
		files     = 3
		chunks    = 16 // per file
		piece     = 4 * 1024
	)
	setFor(t, &evictIdle, 200*time.Millisecond) // a writer may be held up for a moment
	acc := NewWriteBufferAccountant(4 * chunkSize)
	var uploads, partial atomic.Int32
	saveFn := func(_ io.Reader, _, size, _ int64, cleanup func()) {
		time.Sleep(100 * time.Millisecond)
		uploads.Add(1)
		if size < chunkSize {
			partial.Add(1)
		}
		if cleanup != nil {
			cleanup()
		}
	}
	uploaders := util.NewLimitedConcurrentExecutor(4)
	pipelines := make([]*UploadPipeline, files)
	for i := range pipelines {
		pipelines[i] = NewUploadPipeline(uploaders, chunkSize, saveFn, 16, t.TempDir(), acc)
	}
	acc.SetEvictor(func(inUse bool) bool {
		for _, up := range pipelines {
			if up.EvictOneWritableChunk(inUse) {
				return true
			}
		}
		return false
	})

	var writers sync.WaitGroup
	for _, up := range pipelines {
		writers.Add(1)
		go func() {
			defer writers.Done()
			p := make([]byte, piece)
			for off := int64(0); off < chunks*chunkSize; off += piece {
				if _, err := up.SaveDataAt(p, off, true, time.Now().UnixNano()); err != nil {
					t.Errorf("SaveDataAt %d: %v", off, err)
					return
				}
				time.Sleep(time.Millisecond)
			}
		}()
	}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		writers.Wait()
	}()
	if !reservedWithin(finished, 60*time.Second) {
		t.Fatal("the writers do not end")
	}
	for _, up := range pipelines {
		up.FlushAll()
		up.Shutdown()
	}
	if got := uploads.Load(); got != files*chunks {
		t.Errorf("%d uploads for %d chunks, %d of them of less than a chunk", got, files*chunks, partial.Load())
	}
	waitForBudgetRelease(t, acc)
}
