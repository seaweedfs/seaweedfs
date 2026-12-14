package hostlimit

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"
)

// TestFetchProcessHelper is a child process for the fetch tests: it holds one
// fetch slot of the pool in SWBLOCK_TEST_FETCH_DIR, with FetchSlots from
// SWBLOCK_TEST_FETCH_SLOTS, prints HELD, and holds it until stdin closes or
// it is killed. It makes no cut admission, so nothing but the fetch
// initialises the pool.
func TestFetchProcessHelper(t *testing.T) {
	dir := os.Getenv("SWBLOCK_TEST_FETCH_DIR")
	if dir == "" {
		return
	}
	c := DefaultConfig(dir)
	c.NormalSlots = 1
	c.UrgentSlots = 1
	n, err := strconv.Atoi(os.Getenv("SWBLOCK_TEST_FETCH_SLOTS"))
	if err != nil {
		t.Fatal(err)
	}
	c.FetchSlots = n
	l, err := New(c)
	if err != nil {
		t.Fatal(err)
	}
	release, err := l.HoldFetch(context.Background(), "v/child")
	if err != nil {
		t.Fatal(err)
	}
	// The release keeps the slot's file reachable for as long as the child
	// lives; the forced collections show the hold does not depend on luck.
	defer release()
	runtime.GC()
	runtime.GC()
	fmt.Println("HELD")
	_, _ = bufio.NewReader(os.Stdin).ReadByte()
}

// fetchChild starts a child process holding one fetch slot of dir's pool and
// waits until it holds it. The test's cleanup kills it.
func fetchChild(t *testing.T, dir string, slots int) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestFetchProcessHelper$")
	cmd.Env = append(os.Environ(), "SWBLOCK_TEST_FETCH_DIR="+dir, "SWBLOCK_TEST_FETCH_SLOTS="+strconv.Itoa(slots))
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = in.Close(); _ = cmd.Process.Kill(); _ = cmd.Wait() })
	ready := make(chan bool, 1)
	go func() {
		s := bufio.NewScanner(out)
		for s.Scan() {
			if s.Text() == "HELD" {
				ready <- true
				return
			}
		}
		ready <- false
	}()
	select {
	case ok := <-ready:
		if !ok {
			t.Fatal("the fetch child failed before holding a slot")
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the fetch child never held a slot")
	}
	return cmd
}

// A fetch-only start publishes the host's configuration and checks it, as a
// cut admission does: a second process with another FetchSlots is refused
// with ErrConfig on its first fetch, never let in with a cap of its own.
func TestHoldFetchFirstFetchChecksTheHostConfiguration(t *testing.T) {
	c := fetchConfig(t, 1)
	fetchChild(t, c.Directory, 2) // publishes FetchSlots 2 by its fetch alone
	if _, err := os.Stat(filepath.Join(c.Directory, "configuration.json")); err != nil {
		t.Fatalf("a fetch-only start published no configuration: %v", err)
	}
	l := newTest(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	r, err := l.HoldFetch(ctx, keyOnSlot(t, 1, 2))
	if r != nil {
		r()
	}
	if !errors.Is(err, ErrConfig) {
		t.Fatalf("a fetch with FetchSlots 1 beside a process with 2 answered %v, want ErrConfig", err)
	}
}

// A fetch slot dies with its process: a killed holder's slot is taken by a
// waiter in another process.
func TestHoldFetchSlotDiesWithItsProcess(t *testing.T) {
	c := fetchConfig(t, 1)
	child := fetchChild(t, c.Directory, 1)
	l := newTest(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if r, err := l.HoldFetch(ctx, "v/parent"); !errors.Is(err, context.DeadlineExceeded) {
		if r != nil {
			r()
		}
		t.Fatalf("a fetch beside a live holder of the only slot answered %v, want its deadline", err)
	}
	_ = child.Process.Kill()
	_ = child.Wait()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	r, err := l.HoldFetch(ctx2, "v/parent")
	if err != nil {
		t.Fatalf("the killed holder's slot was not freed: %v", err)
	}
	r()
}

// openFDs counts the process's open descriptors where the platform lists
// them (-1 elsewhere).
func openFDs() int {
	if runtime.GOOS != "linux" {
		return -1
	}
	es, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return -1
	}
	return len(es)
}

// settlesTo waits up to a bound for the goroutine (and, on Linux, descriptor)
// count to come back to the baseline plus slack.
func settlesTo(t *testing.T, what string, goroutines, fds int) {
	t.Helper()
	const slack = 3
	deadline := time.Now().Add(time.Second)
	for {
		g, f := runtime.NumGoroutine(), openFDs()
		if g <= goroutines+slack && (fds < 0 || f <= fds+slack) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after %s: %d goroutines (baseline %d), %d descriptors (baseline %d): fetch waits left work behind", what, g, goroutines, f, fds)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Waits that end (at their deadline, or by taking another slot) leave nothing
// running and nothing open while the slot they waited on stays held.
func TestHoldFetchEndedWaitsLeaveNothingBehind(t *testing.T) {
	c := fetchConfig(t, 2)
	homeHolder, otherHolder, w := newTest(t, c), newTest(t, c), newTest(t, c)
	key := keyOnSlot(t, 0, 2)
	rHome := mustHold(t, homeHolder, key) // held for the whole test
	defer rHome()
	otherKey := keyOnSlot(t, 1, 2)
	rOther := mustHold(t, otherHolder, otherKey)
	defer rOther() // releases are idempotent
	g0, f0 := runtime.NumGoroutine(), openFDs()
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		r, err := w.HoldFetch(ctx, key)
		cancel()
		if r != nil {
			r()
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("wait %d with both slots held answered %v, want its deadline", i, err)
		}
	}
	settlesTo(t, "20 waits ended at their deadline", g0, f0)
	// Each fetch below is already waiting (both slots held) when the other
	// slot is freed, so it takes that slot from the waiting path.
	for i := 0; i < 10; i++ {
		if i > 0 {
			rOther = mustHold(t, otherHolder, otherKey)
			defer rOther()
		}
		got := holdAsync(t, w, context.Background(), key)
		select {
		case h := <-got:
			if h.release != nil {
				h.release()
			}
			t.Fatalf("fetch %d returned while both slots were held (err %v)", i, h.err)
		case <-time.After(60 * time.Millisecond):
		}
		rOther()
		select {
		case h := <-got:
			if h.err != nil {
				t.Fatalf("waiting fetch %d: %v", i, h.err)
			}
			h.release()
		case <-time.After(2 * time.Second):
			t.Fatalf("waiting fetch %d never took the freed slot", i)
		}
	}
	settlesTo(t, "10 waiting fetches that took the freed slot", g0, f0)
}

// A context that ends as a slot is taken gets its context's error, and the
// slot is given back: no fetch holds a slot past its context.
func TestHoldFetchCancelledAtTheHandoffHoldsNothing(t *testing.T) {
	c := fetchConfig(t, 1)
	w, later := newTest(t, c), newTest(t, c)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.testFetchLocked = cancel
	r, err := w.HoldFetch(ctx, "v/w")
	if r != nil {
		r()
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("a fetch cancelled as it took its slot answered %v, want its context's error", err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel2()
	r2, err := later.HoldFetch(ctx2, "v/later")
	if err != nil {
		t.Fatalf("the slot a cancelled fetch took was kept: %v", err)
	}
	r2()
}

// The waiting is unordered (a waiter can be passed by other fetches), and
// bounded by the waiter's own context: with others taking and giving back
// the only slot all along, a waiter ends by its deadline, with a slot or with
// its deadline's error.
func TestHoldFetchAPassedWaiterEndsByItsDeadline(t *testing.T) {
	c := fetchConfig(t, 1)
	// The competitors' fetches derive from stopCtx, so stopping cancels a
	// fetch in progress too; the cleanup joins them within a bound.
	stopCtx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		l := newTest(t, c)
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for stopCtx.Err() == nil {
				ctx, cancel := context.WithTimeout(stopCtx, 100*time.Millisecond)
				r, err := l.HoldFetch(ctx, fmt.Sprintf("v/c%d", i))
				cancel()
				if err == nil {
					time.Sleep(5 * time.Millisecond)
					r()
				}
			}
		}(i)
	}
	defer func() {
		stop()
		joined := make(chan struct{})
		go func() { wg.Wait(); close(joined) }()
		select {
		case <-joined:
		case <-time.After(5 * time.Second):
			t.Error("the competing fetches did not stop after their context ended")
		}
	}()
	w := newTest(t, c)
	const deadline = 150 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	start := time.Now()
	r, err := w.HoldFetch(ctx, "v/w")
	took := time.Since(start)
	if r != nil {
		r()
	}
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a passed waiter answered %v, want a slot or its deadline", err)
	}
	if took > deadline+250*time.Millisecond {
		t.Fatalf("a waiter with a %s deadline returned after %s", deadline, took)
	}
}
