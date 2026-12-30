package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Random steps of one volume in the real store, against a plain record of
// what was written. Every write has its own number and fills its block with
// it, so a wrong block names the write it holds. After every cut that
// reports success the published image is compared whole with the record, for
// that image is all that a move or a restore has.
//
// SW_BLOCK_RANDOM_STEPS_SEED is the first seed. SW_BLOCK_RANDOM_STEPS_COUNT
// runs exactly that many, SW_BLOCK_RANDOM_STEPS_SECONDS goes on for that long.
func TestChunkLayerRandomSteps(t *testing.T) {
	number := func(name string, otherwise int64) int64 {
		v := os.Getenv(name)
		if v == "" {
			return otherwise
		}
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return n
	}
	first := number("SW_BLOCK_RANDOM_STEPS_SEED", 1)
	last := first + number("SW_BLOCK_RANDOM_STEPS_COUNT", 10) - 1
	var until time.Time
	if s := number("SW_BLOCK_RANDOM_STEPS_SECONDS", 0); s > 0 {
		until = time.Now().Add(time.Duration(s) * time.Second)
	}
	did := map[string]int{}
	seeds := 0
	for seed := first; (until.IsZero() && seed <= last) || time.Now().Before(until); seed++ {
		seeds++
		if !t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) { runRandomSteps(t, seed, did) }) {
			break
		}
	}
	t.Logf("%d seeds from %d; steps: %v", seeds, first, did)
}

// randomVolume is the volume of one seed and its record. The slices hold a
// write number for each block; 0 is a block of zeros.
type randomVolume struct {
	t     *testing.T
	rng   *rand.Rand
	f     *fakeChunkRemote
	cfg   chunkLayerConfig
	s     *WALStore
	l     *chunkLayerImpl
	path  string
	crash func()

	next      uint64              // number of the last write
	now       []uint64            // acknowledged
	unflushed map[uint32][]uint64 // what a reopen without a stop may leave: the flushed write, then every later one
	published []uint64            // in the image HEAD names
	lsn       uint64              // of the last write in this folder
	steps     []string
	did       map[string]int
	v11       bool

	mu       sync.Mutex
	findings []string // of the package's cross-checks, in the cut that runs
	named    []uint64 // the chunks they name
}

func numberedBlock(n uint64) []byte {
	return bytes.Repeat(binary.LittleEndian.AppendUint64(nil, n), ctBlockSize/8)
}

func runRandomSteps(t *testing.T, seed int64, did map[string]int) {
	v, format := newRandomVolume(t, seed, did)
	strict := shadowFindings
	defer func() { shadowFindings = strict }()
	shadowFindings = v.found
	defer func() {
		if t.Failed() {
			t.Logf("seed %d, format %s, %d steps:\n%s", seed, format, len(v.steps), strings.Join(v.steps, "\n"))
		}
	}()
	v.emptyFolder()
	for range 60 {
		v.step()
	}
	v.move()
	v.readAll()
	v.noFindings("after the last cut")
	assertNoRemoteMisuse(t, v.f)
}

func newRandomVolume(t *testing.T, seed int64, did map[string]int) (*randomVolume, string) {
	rng := rand.New(rand.NewSource(seed))
	format := "v1.1"
	if rng.Intn(4) == 0 {
		format = "v1.0"
		v10Only(t)
	} else {
		withV11Format(t)
	}
	v := &randomVolume{t: t, rng: rng, f: newFakeChunkRemote(), did: did, now: make([]uint64, ctNumBlocks), v11: format == "v1.1"}
	var image []byte
	for b := range v.now {
		if b/ctChunkBlocks != 0 { // chunk 0 is zeros, so HEAD does not name it
			v.next++
			v.now[b] = v.next
		}
		image = append(image, numberedBlock(v.now[b])...)
	}
	v.f.seedHead(t, image, 10, 1)
	v.published = append([]uint64(nil), v.now...)
	v.cfg.Epoch = 1
	return v, format
}

func (v *randomVolume) note(kind, format string, args ...any) {
	v.did[kind]++
	v.steps = append(v.steps, kind+" "+fmt.Sprintf(format, args...))
}

func (v *randomVolume) step() {
	switch n := v.rng.Intn(100); {
	case n < 34:
		v.write(uint32(v.rng.Intn(ctNumBlocks)))
	case n < 46:
		v.flush()
	case n < 68:
		v.read(uint32(v.rng.Intn(ctNumBlocks)))
	case n < 74:
		v.note("drain", "")
		if err := v.s.flusher.flushOnce(); err != nil {
			v.t.Fatal(err)
		}
	case n < 80:
		v.cut()
	case n < 84: // a block in most chunks, so the cut has more than its room
		for c := range ctNumBlocks / ctChunkBlocks {
			if v.rng.Intn(5) > 0 {
				v.write(uint32(c*ctChunkBlocks + v.rng.Intn(ctChunkBlocks)))
			}
		}
		v.cut()
	case n < 89:
		v.failedCut()
	case n < 92:
		v.stop()
	case n < 95:
		v.reopenDirty()
	case n < 98:
		v.move()
	default:
		v.restore()
	}
}

func (v *randomVolume) write(lba uint32) {
	v.next++
	v.note("write", "block %d (chunk %d) = %d", lba, lba/ctChunkBlocks, v.next)
	lsn, err := v.s.Write(lba, numberedBlock(v.next))
	if err != nil {
		v.t.Fatal(err)
	}
	v.lsn = lsn
	if v.unflushed[lba] == nil {
		v.unflushed[lba] = []uint64{v.now[lba]}
	}
	v.unflushed[lba] = append(v.unflushed[lba], v.next)
	v.now[lba] = v.next
}

func (v *randomVolume) flush() {
	v.note("flush", "")
	if _, err := v.s.Sync(); err != nil {
		v.t.Fatal(err)
	}
	v.unflushed = map[uint32][]uint64{}
}

// get reads a block and returns the number of the write it holds.
func (v *randomVolume) get(lba uint32) uint64 {
	v.t.Helper()
	b, err := v.s.Read(lba)
	if err != nil {
		v.t.Fatalf("read block %d: %v", lba, err)
	}
	return v.numberIn(b, lba)
}

func (v *randomVolume) numberIn(b []byte, lba uint32) uint64 {
	v.t.Helper()
	n := binary.LittleEndian.Uint64(b)
	if !bytes.Equal(b, numberedBlock(n)) {
		v.t.Fatalf("block %d is torn", lba)
	}
	return n
}

func (v *randomVolume) read(lba uint32) {
	v.note("read", "block %d (chunk %d)", lba, lba/ctChunkBlocks)
	if got := v.get(lba); got != v.now[lba] {
		v.t.Fatalf("WRONG READ: block %d (chunk %d) holds write %d, want %d", lba, lba/ctChunkBlocks, got, v.now[lba])
	}
}

func (v *randomVolume) readAll() {
	for b := range uint32(ctNumBlocks) {
		v.read(b)
	}
}

// numbers decodes the image that a HEAD names.
func (v *randomVolume) numbers(h chunkHead) []uint64 {
	v.t.Helper()
	img := v.f.imageOf(v.t, h)
	out := make([]uint64, ctNumBlocks)
	for b := range out {
		out[b] = v.numberIn(blockOf(img, uint32(b)), uint32(b))
	}
	return out
}

// storeHead is the HEAD in the store with its whole chunk map.
func (v *randomVolume) storeHead() chunkHead {
	v.f.mu.Lock()
	defer v.f.mu.Unlock()
	return copyChunkHead(v.f.head)
}

// complaints: a cut said that everything written is in the image it names.
// That image, and the one the store's HEAD holds, must be the record; the
// result must name that HEAD; and HEAD is detached only after a detach.
func (v *randomVolume) complaints(by string, r chunkCutResult, detach bool) (out []string) {
	v.t.Helper()
	say := func(format string, args ...any) { out = append(out, fmt.Sprintf(format, args...)) }
	head := v.storeHead()
	if r.Head.Gen != head.Gen || r.Head.Epoch != head.Epoch || r.Head.Holder != head.Holder || r.Head.RemoteLSN != head.RemoteLSN {
		say("%s names HEAD %d.%d %q at %d, the store has %d.%d %q at %d", by, r.Head.Epoch, r.Head.Gen, r.Head.Holder, r.Head.RemoteLSN,
			head.Epoch, head.Gen, head.Holder, head.RemoteLSN)
		return out
	}
	if r.H != head.RemoteLSN || r.H < v.lsn {
		say("%s covers up to %d, HEAD is at %d, the last write at %d", by, r.H, head.RemoteLSN, v.lsn)
	}
	if chunkHeadIsDetached(r.Head) != detach || chunkHeadIsDetached(head) != detach {
		say("%s: detached is %v in the result and %v in the store, want %v", by, chunkHeadIsDetached(r.Head), chunkHeadIsDetached(head), detach)
	}
	named, stored := v.numbers(r.Head), v.numbers(head)
	for b, want := range v.now {
		if named[b] != want {
			flushed := "flushed"
			if v.unflushed[uint32(b)] != nil {
				flushed = "acknowledged, not flushed before"
			}
			say("LOST WRITE: %s succeeded, and its image holds write %d in block %d (chunk %d), want %d (%s)", by, named[b], b, b/ctChunkBlocks, want, flushed)
		}
		if stored[b] != named[b] {
			say("STORE DIFFERS: after %s HEAD holds write %d in block %d (chunk %d), the result names %d", by, stored[b], b, b/ctChunkBlocks, named[b])
		}
	}
	return out
}

func (v *randomVolume) isPublished(by string, r chunkCutResult, detach bool) {
	v.t.Helper()
	for _, c := range v.complaints(by, r, detach) {
		v.t.Error(c)
	}
	if v.t.Failed() { // also by a cross-check in this cut or a failed one before
		v.t.FailNow()
	}
	copy(v.published, v.now)
	v.unflushed = map[uint32][]uint64{} // a cut flushes first
}

// found keeps a finding of the package's strict cross-checks (TestMain) for
// judged, which knows whether it matters.
func (v *randomVolume) found(msg string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.findings = append(v.findings, msg)
	var c uint64
	if n, _ := fmt.Sscanf(msg, "candidate oracle: chunk %d ", &c); n == 1 {
		v.named = append(v.named, c)
	}
}

// judged runs a cut and judges what the cross-checks found in it. On format
// v1.1 any difference fails. On v1.0 an entry that the log kept from before a
// restart, at or below HEAD's position, may land without a note: a chunk
// that only has such entries, and HEAD's bytes, is no loss and is counted.
func (v *randomVolume) judged(cut func() (chunkCutResult, error)) (chunkCutResult, error) {
	v.t.Helper()
	open := v.notKept()
	v.noFindings("before the cut")
	v.l.testShadowCheck = func(miss, extra []uint64) {
		v.mu.Lock()
		defer v.mu.Unlock()
		v.named = append(append(v.named, miss...), extra...)
	}
	r, err := cut()
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.v11 && len(v.findings)+len(v.named) > 0 {
		v.t.Errorf("CROSS-CHECK: chunks %v: %s", v.named, strings.Join(v.findings, "; "))
	}
	for _, c := range v.named {
		if open[c] != "" {
			v.t.Errorf("CROSS-CHECK: chunk %d, %s: %s", c, open[c], strings.Join(v.findings, "; "))
		}
		v.did["kept-entry"]++
	}
	v.findings, v.named = nil, nil // judged
	return r, err
}

// noFindings fails for what the cross-checks found since the last cut was
// judged: only a cut's findings can be no loss.
func (v *randomVolume) noFindings(when string) {
	v.t.Helper()
	v.mu.Lock()
	defer v.mu.Unlock()
	if len(v.findings) > 0 {
		v.t.Errorf("CROSS-CHECK %s: %s", when, strings.Join(v.findings, "; "))
	}
}

// notKept says for each chunk what it has that HEAD lacks ("" = nothing): a
// log entry above HEAD's position, or a local block with other bytes.
func (v *randomVolume) notKept() []string {
	v.t.Helper()
	l := v.l
	out := make([]string, l.numChunks)
	img := v.f.imageOf(v.t, v.storeHead())
	for b := range uint64(ctNumBlocks) {
		data, local, err := l.readLocalBlock(b, &cutCOWWindow{}, make([]byte, ctBlockSize))
		if err != nil {
			v.t.Fatal(err)
		}
		if local && !bytes.Equal(data, blockOf(img, uint32(b))) {
			out[l.chunkOf(b)] = fmt.Sprintf("block %d differs from HEAD", b)
		}
	}
	l.stMu.Lock()
	base := l.remoteLSN
	l.stMu.Unlock()
	for _, e := range l.s.dm.snapshot() {
		if e.LSN > base {
			out[l.chunkOf(e.LBA)] = fmt.Sprintf("block %d has a log entry at %d, HEAD is at %d", e.LBA, e.LSN, base)
		}
	}
	return out
}

func (v *randomVolume) cut() {
	v.note("cut", "")
	r, err := v.judged(func() (chunkCutResult, error) { return v.l.Cut(ctTimeout(v.t)) })
	if err != nil {
		v.t.Fatalf("cut: %v", err)
	}
	v.isPublished("the cut", r, false)
}

// failedCut lets the store refuse a cut's first upload, not apply its commit,
// or apply the commit and lose the reply. A commit in doubt is settled by a
// cut at once. Only a fault that the cut has met is counted.
func (v *randomVolume) failedCut() {
	fault := []string{"upload-refused", "commit-not-applied", "commit-reply-lost"}[v.rng.Intn(3)]
	v.note("cut-with-a-fault", "%s", fault)
	ctx, cancel := context.WithCancel(ctTimeout(v.t))
	defer cancel()
	entered := make(chan string, 1)
	v.f.mu.Lock()
	puts := v.f.putCalls
	switch fault {
	case "upload-refused":
		v.f.failPut, v.f.putEntered = errFakeRemoteDown, entered
	case "commit-not-applied":
		v.f.casModes = []fakeCASMode{casUnknownNotApplied}
	default:
		v.f.casModes = []fakeCASMode{casAppliedLost}
	}
	v.f.mu.Unlock()
	watched := make(chan struct{})
	go func() { // a refused upload is tried again until the cut is given up
		defer close(watched)
		select {
		case <-entered:
			cancel()
		case <-ctx.Done():
		}
	}()
	r, err := v.judged(func() (chunkCutResult, error) { return v.l.Cut(ctx) })
	cancel()
	<-watched
	v.f.mu.Lock()
	met := len(v.f.casModes) == 0
	if fault == "upload-refused" {
		met = v.f.putCalls > puts
	}
	v.f.failPut, v.f.putEntered, v.f.casModes = nil, nil, nil
	v.f.mu.Unlock()
	if met {
		v.did[fault]++
	}
	if met {
		if bad := v.afterFault(fault); bad != "" {
			v.t.Fatal(bad)
		}
	}
	if err == nil && (!met || fault == "commit-reply-lost") { // it had nothing to send, or read the commit back
		v.isPublished("the cut", r, false)
		return
	}
	if !met || !errors.Is(err, errChunkCASOutcomeUnknown) && !errors.Is(err, errChunkRemoteUnavailable) && !errors.Is(err, context.Canceled) {
		v.t.Fatalf("a cut with the fault %s (met: %v): %v", fault, met, err)
	}
	if fault != "upload-refused" {
		v.cut()
	}
}

// afterFault: a commit that was applied, its reply lost, is in the store whole,
// before anything is tried again; after the other faults HEAD holds the last
// published image.
func (v *randomVolume) afterFault(fault string) string {
	v.t.Helper()
	want := v.published
	if fault == "commit-reply-lost" {
		want = v.now
	}
	var bad []string
	for b, got := range v.numbers(v.storeHead()) {
		if got != want[b] {
			bad = append(bad, fmt.Sprintf("LOST WRITE: after %s HEAD holds write %d in block %d (chunk %d), want %d", fault, got, b, b/ctChunkBlocks, want[b]))
		}
	}
	return strings.Join(bad, "|")
}

func (v *randomVolume) attach(fresh bool) {
	v.cfg.FreshFromHead = fresh
	v.l = mustAttach(v.t, v.s, v.f, v.cfg).(*chunkLayerImpl)
	if v.l.v11 != v.v11 {
		v.t.Fatalf("the layer runs format v1.1: %v, want %v", v.l.v11, v.v11)
	}
}

func (v *randomVolume) closeLayer() {
	if err := v.l.Close(); err != nil {
		v.t.Fatal(err)
	}
}

func (v *randomVolume) stop() {
	v.note("stop", "and start")
	v.closeLayer()
	if err := v.s.Close(); err != nil {
		v.t.Fatal(err)
	}
	v.s, v.crash = reopen(v.t, v.path)
	v.unflushed = map[uint32][]uint64{} // a clean stop flushes
	v.attach(false)
}

// reopenDirty closes the files without the store's own stop and opens them
// again: no last flush, no mark of a clean stop. The layer is closed first and
// the files keep every byte, so it is neither a killed process nor a power
// loss. A write that was not flushed may be there or not; only these blocks
// are read, for a read fetches the whole chunk.
func (v *randomVolume) reopenDirty() {
	v.note("reopen-dirty", "")
	v.closeLayer()
	v.crash()
	v.s, v.crash = reopen(v.t, v.path)
	v.attach(false)
	for b := range uint32(ctNumBlocks) {
		may := v.unflushed[b]
		if may == nil {
			continue
		}
		got, ok := v.get(b), false
		for _, n := range may {
			ok = ok || n == got
		}
		if !ok {
			v.t.Fatalf("WRONG READ: after a reopen block %d (chunk %d) holds write %d, want one of %v", b, b/ctChunkBlocks, got, may)
		}
		v.now[b] = got
	}
	v.lsn = 0 // the last write may be gone
	v.unflushed = map[uint32][]uint64{}
}

// emptyFolder starts the volume from HEAD in a new folder.
func (v *randomVolume) emptyFolder() {
	epoch := v.cfg.Epoch + 1
	v.cfg = ctConfig(epoch)
	if v.rng.Intn(2) == 0 {
		v.cfg.COWSpillLimit = 2 * ctChunkBytes // half of it: more than one changed chunk is staged first
	}
	v.note("start", "in an empty folder, epoch %d, room %d", epoch, v.cfg.COWSpillLimit)
	v.s, v.path, v.crash = crashableStore(v.t)
	if err := v.s.SeedChunkFrontier(v.f.stats().head.RemoteLSN); err != nil {
		v.t.Fatal(err)
	}
	v.unflushed, v.lsn = map[uint32][]uint64{}, 0
	v.attach(true)
	if v.rng.Intn(3) == 0 {
		v.readAll()
	}
}

func (v *randomVolume) move() {
	v.note("move", "")
	r, err := v.judged(func() (chunkCutResult, error) { return v.l.Detach(ctTimeout(v.t)) })
	if err != nil {
		v.t.Fatalf("detach: %v", err)
	}
	v.isPublished("the detach", r, true)
	v.closeLayer()
	v.crash()
	v.emptyFolder()
}

// restore: the folder is lost, the last image is all there is.
func (v *randomVolume) restore() {
	v.note("restore", "from the last image")
	v.closeLayer()
	v.crash()
	copy(v.now, v.published)
	v.emptyFolder()
}

// The checks of the random steps see what they are for: one planted fault for
// each, on a volume whose own cut is right.
func TestRandomStepsChecksSeeAPlantedFault(t *testing.T) {
	// oldChunk1 puts the first image's chunk 1 back into the store's HEAD.
	oldChunk1 := func(v *randomVolume) {
		v.f.mu.Lock()
		defer v.f.mu.Unlock()
		v.f.head = copyChunkHead(v.f.head)
		v.f.head.Chunks[1] = v.f.heads[0].Chunks[1]
	}
	for _, tc := range []struct {
		name, want string
		detach     bool
		plant      func(*randomVolume, *chunkCutResult)
	}{
		{name: "nothing", plant: func(*randomVolume, *chunkCutResult) {}},
		{name: "nothing, detached", detach: true, plant: func(*randomVolume, *chunkCutResult) {}},
		{name: "a right result over a wrong store", want: "STORE DIFFERS", plant: func(v *randomVolume, _ *chunkCutResult) { oldChunk1(v) }},
		{name: "a write is missing", want: "LOST WRITE", plant: func(v *randomVolume, _ *chunkCutResult) { v.now[4]++ }},
		{name: "a move that left HEAD attached", want: "detached is", detach: true, plant: func(v *randomVolume, _ *chunkCutResult) {
			v.f.mu.Lock()
			defer v.f.mu.Unlock()
			v.f.head.State = ""
		}},
		{name: "a result of another HEAD", want: "names HEAD", plant: func(_ *randomVolume, r *chunkCutResult) { r.Head.Gen-- }},
	} {
		for seed, format := range map[int64]string{1: "v1.1", 3: "v1.0"} {
			t.Run(tc.name+", "+format, func(t *testing.T) {
				v, is := newRandomVolume(t, seed, map[string]int{})
				if is != format {
					t.Fatalf("setup: seed %d is %s", seed, is)
				}
				v.emptyFolder()
				v.write(4)
				cut := v.l.Cut
				if tc.detach {
					cut = v.l.Detach
				}
				r, err := cut(ctTimeout(t))
				if err != nil {
					t.Fatal(err)
				}
				tc.plant(v, &r)
				got := strings.Join(v.complaints("the cut", r, tc.detach), "; ")
				if (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) {
					t.Fatalf("complaints %q, want %q", got, tc.want)
				}
			})
		}
	}
	t.Run("a lost applied commit", func(t *testing.T) {
		v, _ := newRandomVolume(t, 1, map[string]int{})
		v.emptyFolder()
		v.write(4)
		v.f.mu.Lock()
		v.f.casModes = []fakeCASMode{casAppliedLost}
		v.f.mu.Unlock()
		if _, err := v.l.Cut(ctTimeout(t)); err != nil && !errors.Is(err, errChunkCASOutcomeUnknown) {
			t.Fatal(err)
		}
		if bad := v.afterFault("commit-reply-lost"); bad != "" {
			t.Fatal(bad)
		}
		oldChunk1(v)
		if v.afterFault("commit-reply-lost") == "" {
			t.Fatal("the commit is gone from the store, and the check is silent")
		}
	})
}
