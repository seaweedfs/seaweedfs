//go:build linux

package fuse_handover

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

const (
	blockSize  = 1 << 20
	bigBlocks  = 128 // streaming reader file: 128 MiB
	mmapBlocks = 4
	treeDirs   = 12
	treeFiles  = 30
	listFiles  = 600
)

// blockData is the content of 1 MiB block idx of a test file.
func blockData(seed, idx int) []byte {
	r := rand.New(rand.NewPCG(uint64(seed), uint64(idx)))
	b := make([]byte, blockSize)
	for i := 0; i < len(b); i += 8 {
		v := r.Uint64()
		for j := 0; j < 8; j++ {
			b[i+j] = byte(v >> (8 * j))
		}
	}
	return b
}

type failures struct {
	mu   sync.Mutex
	list []string
}

func (f *failures) addf(format string, args ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.list) < 50 {
		f.list = append(f.list, fmt.Sprintf(format, args...))
	}
}

func (f *failures) require(t *testing.T) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	require.Empty(t, f.list, "operations failed during the handover")
}

// helper runs the test binary as a helper process, so that the test has
// processes other than itself to hold and contend locks, and to sit in a
// working directory inside the mount.
type helper struct {
	cmd   *exec.Cmd
	stdin io.WriteCloser
	out   *bufio.Reader
}

func startHelper(t *testing.T, dir, mode string, args ...string) *helper {
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperProcess$")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "FUSE_HANDOVER_HELPER="+mode, "FUSE_HANDOVER_ARGS="+strings.Join(args, "\n"))
	in, err := cmd.StdinPipe()
	require.NoError(t, err)
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	h := &helper{cmd: cmd, stdin: in, out: bufio.NewReader(out)}
	t.Cleanup(func() { h.stdin.Close(); cmd.Process.Kill(); cmd.Wait() })
	return h
}

// line reads one output line, or fails after the timeout.
func (h *helper) line(timeout time.Duration) (string, error) {
	type res struct {
		s   string
		err error
	}
	ch := make(chan res, 1)
	go func() {
		s, err := h.out.ReadString('\n')
		ch <- res{strings.TrimSpace(s), err}
	}()
	select {
	case r := <-ch:
		return r.s, r.err
	case <-time.After(timeout):
		return "", fmt.Errorf("no output within %v", timeout)
	}
}

// finish closes the helper's stdin, which ends it, and returns what it printed.
func (h *helper) finish(timeout time.Duration) (string, error) {
	h.stdin.Close()
	s, err := h.line(timeout)
	if err != nil {
		// A helper stuck in the mount would keep Wait from returning.
		h.cmd.Process.Kill()
	}
	h.cmd.Wait()
	return s, err
}

// TestHelperProcess is the helper process, not a test.
func TestHelperProcess(t *testing.T) {
	mode := os.Getenv("FUSE_HANDOVER_HELPER")
	if mode == "" {
		t.Skip("helper process")
	}
	args := strings.Split(os.Getenv("FUSE_HANDOVER_ARGS"), "\n")
	stdinClosed := make(chan struct{})
	go func() {
		io.Copy(io.Discard, os.Stdin)
		close(stdinClosed)
	}()
	switch mode {
	case "trylocks": // args: flock file, posix file
		fmt.Println(tryLocks(args[0], args[1]))
	case "holdposix", "setlkw": // args: file
		f, err := os.OpenFile(args[0], os.O_RDWR, 0)
		if err != nil {
			fmt.Println("error open:", err)
			os.Exit(0)
		}
		cmd := syscall.F_SETLK
		if mode == "setlkw" {
			cmd = syscall.F_SETLKW
		}
		lk := syscall.Flock_t{Type: syscall.F_WRLCK, Whence: 0, Start: 0, Len: 0}
		if err := syscall.FcntlFlock(f.Fd(), cmd, &lk); err != nil {
			fmt.Println("error lock:", err)
			os.Exit(0)
		}
		fmt.Println("locked")
		<-stdinClosed
	case "cwd": // runs in a directory inside the mount
		want, _ := os.Getwd()
		var loops, errs int
		first := ""
		note := func(format string, a ...any) {
			errs++
			if first == "" {
				first = fmt.Sprintf(format, a...)
			}
		}
	loop:
		for {
			select {
			case <-stdinClosed:
				break loop
			default:
			}
			loops++
			if wd, err := os.Getwd(); err != nil || wd != want {
				note("getwd %q %v", wd, err)
			}
			if _, err := os.Stat("."); err != nil {
				note("stat .: %v", err)
			}
			payload := []byte(fmt.Sprintf("loop %d", loops))
			if err := os.WriteFile("rel.txt", payload, 0o644); err != nil {
				note("write: %v", err)
			} else if got, err := os.ReadFile("rel.txt"); err != nil || !bytes.Equal(got, payload) {
				note("read back %q %v", got, err)
			}
			if _, err := os.ReadDir("."); err != nil {
				note("readdir: %v", err)
			}
			time.Sleep(5 * time.Millisecond)
		}
		fmt.Printf("errors=%d loops=%d first=%s\n", errs, loops, first)
	}
	os.Exit(0)
}

func errName(err error) string {
	switch err {
	case nil:
		return "ok"
	case syscall.EAGAIN:
		return "EAGAIN"
	case syscall.EACCES:
		return "EACCES"
	}
	return err.Error()
}

func tryLocks(flockFile, posixFile string) string {
	f1, err := os.OpenFile(flockFile, os.O_RDWR, 0)
	if err != nil {
		return "error open flock file: " + err.Error()
	}
	defer f1.Close()
	f2, err := os.OpenFile(posixFile, os.O_RDWR, 0)
	if err != nil {
		return "error open posix file: " + err.Error()
	}
	defer f2.Close()
	fl := syscall.Flock(int(f1.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	lk := syscall.Flock_t{Type: syscall.F_WRLCK, Whence: 0, Start: 0, Len: 0}
	px := syscall.FcntlFlock(f2.Fd(), syscall.F_SETLK, &lk)
	return fmt.Sprintf("flock=%s posix=%s", errName(fl), errName(px))
}

// workloads is everything the scenario keeps running through the handovers.
type workloads struct {
	t   *testing.T
	mnt string

	stop  chan struct{}
	wg    sync.WaitGroup
	fails failures

	appended    atomic.Int64
	appendGap   atomic.Int64 // longest time between two appends, ns
	readerBytes atomic.Int64
	readerPass  atomic.Int64
	walkPasses  atomic.Int64
	unlinkedOps atomic.Int64
	probeMax    atomic.Int64 // longest stat of the mount, ns

	lockFlock, lockPosix *os.File
	cwd                  *helper
	mm                   []byte
	listing              *os.File
	listingNames         []string
	created              *os.File
	renamed              *os.File
	renamedName          string
	unlinkedPath         string
	unlinked             *os.File
	flockPath, posixPath string
}

func (w *workloads) p(parts ...string) string {
	return filepath.Join(append([]string{w.mnt}, parts...)...)
}

func (w *workloads) setup() {
	t := w.t
	require.NoError(t, os.MkdirAll(w.p("cwd"), 0o755))
	require.NoError(t, os.MkdirAll(w.p("locks"), 0o755))

	// The streaming reader's file, and the mmap file, written and dropped from
	// the page cache so that the reads after the handover reach the mount.
	writeBlocks := func(path string, seed, blocks int) {
		f, err := os.Create(path)
		require.NoError(t, err)
		for i := 0; i < blocks; i++ {
			_, err := f.Write(blockData(seed, i))
			require.NoError(t, err)
		}
		require.NoError(t, f.Sync())
		require.NoError(t, unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED))
		require.NoError(t, f.Close())
	}
	writeBlocks(w.p("big.bin"), 1, bigBlocks)
	writeBlocks(w.p("mm.bin"), 2, mmapBlocks)

	for d := 0; d < treeDirs; d++ {
		dir := w.p("tree", fmt.Sprintf("d%02d", d))
		require.NoError(t, os.MkdirAll(dir, 0o755))
		for i := 0; i < treeFiles; i++ {
			require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%03d", i)), []byte("x"), 0o644))
		}
	}
	require.NoError(t, os.MkdirAll(w.p("listing"), 0o755))
	for i := 0; i < listFiles; i++ {
		name := fmt.Sprintf("an-entry-with-a-rather-long-name-%04d", i)
		w.listingNames = append(w.listingNames, name)
		require.NoError(t, os.WriteFile(w.p("listing", name), nil, 0o644))
	}
	w.flockPath, w.posixPath = w.p("locks", "flock.f"), w.p("locks", "posix.f")
	require.NoError(t, os.WriteFile(w.flockPath, []byte("f"), 0o644))
	require.NoError(t, os.WriteFile(w.posixPath, []byte("p"), 0o644))
}

func (w *workloads) start() {
	t := w.t

	// A held flock and a held POSIX lock. The test process owns them; another
	// process is told it cannot have them.
	var err error
	w.lockFlock, err = os.OpenFile(w.flockPath, os.O_RDWR, 0)
	require.NoError(t, err)
	t.Cleanup(func() { w.lockFlock.Close() })
	require.NoError(t, syscall.Flock(int(w.lockFlock.Fd()), syscall.LOCK_EX))
	w.lockPosix, err = os.OpenFile(w.posixPath, os.O_RDWR, 0)
	require.NoError(t, err)
	t.Cleanup(func() { w.lockPosix.Close() })
	lk := syscall.Flock_t{Type: syscall.F_WRLCK, Whence: 0, Start: 0, Len: 0}
	require.NoError(t, syscall.FcntlFlock(w.lockPosix.Fd(), syscall.F_SETLK, &lk))
	w.requireLocksHeld("before the first handover")

	// A process whose working directory is inside the mount.
	w.cwd = startHelper(t, w.p("cwd"), "cwd")

	// An mmap that is read only after the handover.
	mf, err := os.Open(w.p("mm.bin"))
	require.NoError(t, err)
	w.mm, err = syscall.Mmap(int(mf.Fd()), 0, mmapBlocks*blockSize, syscall.PROT_READ, syscall.MAP_SHARED)
	require.NoError(t, err)
	t.Cleanup(func() { syscall.Munmap(w.mm); mf.Close() })

	// A directory listing in progress.
	w.listing, err = os.Open(w.p("listing"))
	require.NoError(t, err)
	t.Cleanup(func() { w.listing.Close() })
	first, err := w.listing.Readdirnames(100)
	require.NoError(t, err)
	require.Len(t, first, 100)
	w.listingNames = nil // what was read so far is kept in the slice below
	w.listingNames = append(w.listingNames, first...)

	// A file created and written, not yet closed.
	w.created, err = os.Create(w.p("created-open.txt"))
	require.NoError(t, err)
	t.Cleanup(func() { w.created.Close() })
	_, err = w.created.WriteString("part1-")
	require.NoError(t, err)

	// A file renamed while open, and written on.
	w.renamedName = w.p("rename-a.txt")
	w.renamed, err = os.Create(w.renamedName)
	require.NoError(t, err)
	t.Cleanup(func() { w.renamed.Close() })
	_, err = w.renamed.WriteString("one-")
	require.NoError(t, err)
	require.NoError(t, os.Rename(w.renamedName, w.p("rename-b.txt")))
	w.renamedName = w.p("rename-b.txt")

	// An unlinked temp file, written and read back.
	w.unlinkedPath = w.p("unlinked.tmp")
	w.unlinked, err = os.OpenFile(w.unlinkedPath, os.O_RDWR|os.O_CREATE, 0o644)
	require.NoError(t, err)
	t.Cleanup(func() { w.unlinked.Close() })
	require.NoError(t, os.Remove(w.unlinkedPath))

	w.goRun(w.appender)
	w.goRun(w.streamReader)
	w.goRun(w.unlinkedWriter)
	w.goRun(w.walker)
	w.goRun(w.prober)
}

func (w *workloads) goRun(f func()) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		f()
	}()
}

func (w *workloads) stopped() bool {
	select {
	case <-w.stop:
		return true
	default:
		return false
	}
}

func (w *workloads) appender() {
	f, err := os.OpenFile(w.p("append.log"), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		w.fails.addf("appender: open: %v", err)
		return
	}
	defer f.Close()
	last := time.Now()
	for i := 0; !w.stopped(); i++ {
		if _, err := f.Write([]byte(fmt.Sprintf("%08d\n", i))); err != nil {
			w.fails.addf("appender: write %d: %v", i, err)
			return
		}
		now := time.Now()
		if gap := int64(now.Sub(last)); gap > w.appendGap.Load() {
			w.appendGap.Store(gap)
		}
		last = now
		w.appended.Add(1)
		time.Sleep(5 * time.Millisecond)
	}
}

func (w *workloads) streamReader() {
	f, err := os.Open(w.p("big.bin"))
	if err != nil {
		w.fails.addf("reader: open: %v", err)
		return
	}
	defer f.Close()
	buf := make([]byte, blockSize)
	for !w.stopped() {
		i := 0
		for ; i < bigBlocks && !w.stopped(); i++ {
			if _, err := io.ReadFull(f, buf); err != nil {
				w.fails.addf("reader: block %d: %v", i, err)
				return
			}
			if !bytes.Equal(buf, blockData(1, i)) {
				w.fails.addf("reader: block %d has the wrong content", i)
				return
			}
			w.readerBytes.Add(blockSize)
			time.Sleep(15 * time.Millisecond)
		}
		if i < bigBlocks {
			// Stopped in the middle: not a pass.
			break
		}
		w.readerPass.Add(1)
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			w.fails.addf("reader: seek: %v", err)
			return
		}
	}
}

func unlinkedBlock(i int) []byte {
	b := make([]byte, 4096)
	for j := range b {
		b[j] = byte(i*7 + j)
	}
	return b
}

func (w *workloads) unlinkedWriter() {
	for i := 0; !w.stopped(); i++ {
		if _, err := w.unlinked.WriteAt(unlinkedBlock(i), int64(i)*4096); err != nil {
			w.fails.addf("unlinked: write %d: %v", i, err)
			return
		}
		j := i / 2
		got := make([]byte, 4096)
		if _, err := w.unlinked.ReadAt(got, int64(j)*4096); err != nil || !bytes.Equal(got, unlinkedBlock(j)) {
			w.fails.addf("unlinked: read back %d: %v", j, err)
			return
		}
		w.unlinkedOps.Add(1)
		time.Sleep(8 * time.Millisecond)
	}
}

func (w *workloads) walker() {
	for !w.stopped() {
		files := 0
		err := filepath.WalkDir(w.p("tree"), func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() {
				files++
			}
			time.Sleep(time.Millisecond)
			return nil
		})
		if err != nil {
			w.fails.addf("walker: %v", err)
			return
		}
		if files != treeDirs*treeFiles {
			w.fails.addf("walker: %d files, want %d", files, treeDirs*treeFiles)
			return
		}
		w.walkPasses.Add(1)
	}
}

// prober measures what an application sees of the pause: the longest stat.
func (w *workloads) prober() {
	for !w.stopped() {
		t0 := time.Now()
		if _, err := os.Stat(w.mnt); err != nil {
			w.fails.addf("prober: %v", err)
			return
		}
		if d := int64(time.Since(t0)); d > w.probeMax.Load() {
			w.probeMax.Store(d)
		}
		time.Sleep(time.Millisecond)
	}
}

func (w *workloads) requireLocksHeld(when string) {
	h := startHelper(w.t, w.mnt, "trylocks", w.flockPath, w.posixPath)
	got, err := h.line(20 * time.Second)
	require.NoError(w.t, err)
	require.Equal(w.t, "flock=EAGAIN posix=EAGAIN", strings.Replace(got, "posix=EACCES", "posix=EAGAIN", 1), "locks %s", when)
}

// afterHandover checks what is checked after each handover, with everything
// still running.
func (w *workloads) afterHandover(n int) {
	t := w.t
	w.requireLocksHeld(fmt.Sprintf("after handover %d", n))
	switch n {
	case 1:
		// Pages never touched before: they come from the new process.
		for i := 0; i < mmapBlocks; i++ {
			require.True(t, bytes.Equal(w.mm[i*blockSize:(i+1)*blockSize], blockData(2, i)), "mmap block %d after the handover", i)
		}
		// Write on to the open, renamed file, then rename it again.
		_, err := w.renamed.WriteString("two-")
		require.NoError(t, err)
		require.NoError(t, os.Rename(w.renamedName, w.p("rename-c.txt")))
		w.renamedName = w.p("rename-c.txt")
	case 2:
		_, err := w.renamed.WriteString("three")
		require.NoError(t, err)
	}
	// The mount is the same one and answers.
	require.NoError(t, os.WriteFile(w.p(fmt.Sprintf("after-%d.txt", n)), []byte("after"), 0o644))
}

// finish stops the workloads and checks what each of them saw.
func (w *workloads) finish() {
	t := w.t
	close(w.stop)
	w.wg.Wait()
	w.fails.require(t)
	require.Greater(t, w.appended.Load(), int64(100), "the appender ran")
	require.GreaterOrEqual(t, w.readerPass.Load(), int64(1), "the reader read the file through at least once")
	require.GreaterOrEqual(t, w.walkPasses.Load(), int64(3), "the walker finished some passes")
	require.Greater(t, w.unlinkedOps.Load(), int64(50))

	// The appended file is complete and in order.
	data, err := os.ReadFile(w.p("append.log"))
	require.NoError(t, err)
	lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	require.Len(t, lines, int(w.appended.Load()), "appended lines")
	for i, l := range lines {
		if l != fmt.Sprintf("%08d", i) {
			require.Failf(t, "append.log", "line %d is %q", i, l)
		}
	}

	// The unlinked file holds everything written to it.
	n := int(w.unlinkedOps.Load())
	for i := 0; i < n; i++ {
		got := make([]byte, 4096)
		_, err := w.unlinked.ReadAt(got, int64(i)*4096)
		require.NoError(t, err)
		require.True(t, bytes.Equal(got, unlinkedBlock(i)), "unlinked block %d", i)
	}
	require.NoError(t, w.unlinked.Close())

	// The listing in progress continues with no entry skipped or repeated.
	rest, err := w.listing.Readdirnames(-1)
	require.NoError(t, err)
	seen := append(append([]string(nil), w.listingNames...), rest...)
	sort.Strings(seen)
	want := make([]string, listFiles)
	for i := range want {
		want[i] = fmt.Sprintf("an-entry-with-a-rather-long-name-%04d", i)
	}
	require.Equal(t, want, seen, "directory listing across the handovers")
	w.listing.Close()

	// A file created before and closed after.
	_, err = w.created.WriteString("part2")
	require.NoError(t, err)
	require.NoError(t, w.created.Close())
	got, err := os.ReadFile(w.p("created-open.txt"))
	require.NoError(t, err)
	require.Equal(t, "part1-part2", string(got))

	// The renamed open file.
	require.NoError(t, w.renamed.Close())
	got, err = os.ReadFile(w.p("rename-c.txt"))
	require.NoError(t, err)
	require.Equal(t, "one-two-three", string(got))
	for _, old := range []string{"rename-a.txt", "rename-b.txt"} {
		_, err := os.Stat(w.p(old))
		require.True(t, os.IsNotExist(err), "%s still exists: %v", old, err)
	}

	// The working directory inside the mount.
	out, err := w.cwd.finish(20 * time.Second)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(out, "errors=0 "), "cwd process: %s", out)

	// The locks are still held, and released when their owner lets go.
	w.requireLocksHeld("at the end")
	require.NoError(t, syscall.Flock(int(w.lockFlock.Fd()), syscall.LOCK_UN))
	lk := syscall.Flock_t{Type: syscall.F_UNLCK, Whence: 0, Start: 0, Len: 0}
	require.NoError(t, syscall.FcntlFlock(w.lockPosix.Fd(), syscall.F_SETLK, &lk))
	h := startHelper(t, w.mnt, "trylocks", w.flockPath, w.posixPath)
	res, err := h.line(20 * time.Second)
	require.NoError(t, err)
	require.Equal(t, "flock=ok posix=ok", res, "locks after the owner released them")
	w.lockFlock.Close()
	w.lockPosix.Close()
}
