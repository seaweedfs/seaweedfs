package durable_test

// Giving space back after files are deleted: a guest discard is a write of
// zeros to every whole chunk inside its range, and the rest is ignored.
//
// Each body takes the way
// the zeros arrive as a parameter:
//
//	zeros    whole chunks of zeros sent as plain writes: what a discard must
//	         be equal to. This arm keeps the body honest.
//	discard  the command itself. While the target answers Invalid Opcode this
//	         arm skips and says what it will check. It runs by itself as soon
//	         as the command answers.
//
// Only TestSpaceBack_DeletedTreeLeavesTheStore fails for the missing command,
// so a build without it can never look finished.

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"path"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

const (
	sbWait        = 10 * time.Second // no step here waits for anything but this process
	sbDiscardOp   = 0x09             // NVMe Dataset Management
	sbCommandSize = 32 << 20         // the start value of the limit for one command
)

// spaceBackOn turns the discard command on for a volume. It is off by default.
func spaceBackOn(cfg *durable.ProviderConfig) { cfg.SpaceBack = true }

type sbRange struct {
	lba    uint64
	blocks uint32
}

// sbVolume is one served volume: its NVMe handler, its store and its remote.
type sbVolume struct {
	t           *testing.T
	f           *testutil.LayoutFixture
	p           *durable.DurableProvider
	s           storage.LogicalStorage
	b           frontend.Backend
	h           *nvme.IOHandler
	remote      *chunkstore.LayoutRemote
	chunkBlocks uint32
	gets        atomic.Int64
	byCommand   bool // the zeros of this test arrive by the command
}

func sbOpen(t *testing.T, f *testutil.LayoutFixture, root string, view frontend.ProjectionView, blocks, chunkBlocks uint32) *sbVolume {
	t.Helper()
	return sbOpenWith(t, f, root, view, blocks, chunkBlocks, spaceBackOn)
}

func sbOpenWith(t *testing.T, f *testutil.LayoutFixture, root string, view frontend.ProjectionView, blocks, chunkBlocks uint32, set func(*durable.ProviderConfig)) *sbVolume {
	t.Helper()
	v := &sbVolume{t: t, f: f, chunkBlocks: chunkBlocks}
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: root, BlockSize: 4096, NumBlocks: blocks, ChunkBlocks: chunkBlocks}
	f.Configure(&cfg)
	set(&cfg)
	open := cfg.ChunkLayoutRemoteFor
	cfg.ChunkLayoutRemoteFor = func(name string, me layout.HolderID) (storage.ChunkRemote, error) {
		r, err := open(name, me)
		if err == nil {
			v.remote = r.(*chunkstore.LayoutRemote)
		}
		return r, err
	}
	p, err := durable.NewDurableProvider(cfg, view)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	v.p, v.s = p, openRecovered(t, p)
	b, err := p.Open(context.Background(), "v1")
	if err != nil {
		t.Fatal(err)
	}
	v.b = b
	v.h = nvme.NewIOHandler(nvme.HandlerConfig{Backend: b, BlockSize: 4096, VolumeSize: uint64(blocks) * 4096})
	return v
}

func sbFresh(t *testing.T) *sbVolume {
	t.Helper()
	return sbOpen(t, testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks), t.TempDir(), v1View(), pcBlocks, pcChunkBlocks)
}

func (v *sbVolume) write(lba uint32, data []byte) error {
	r := v.h.Handle(context.Background(), nvme.IOCommand{Opcode: 0x01, NSID: 1, SLBA: uint64(lba), NLB: uint32(len(data) / 4096), Data: data})
	if err := r.AsError(); err != nil {
		return fmt.Errorf("write of LBA %d: %w", lba, err)
	}
	return nil
}

func (v *sbVolume) mustWrite(lba uint32, data []byte) {
	v.t.Helper()
	if err := v.write(lba, data); err != nil {
		v.t.Fatal(err)
	}
}

func (v *sbVolume) flush() error {
	if err := v.h.Handle(context.Background(), nvme.IOCommand{Opcode: 0x00, NSID: 1}).AsError(); err != nil {
		return fmt.Errorf("flush: %w", err)
	}
	return nil
}

func (v *sbVolume) mustFlush() {
	v.t.Helper()
	if err := v.flush(); err != nil {
		v.t.Fatal(err)
	}
}

func (v *sbVolume) mustRead(lba, blocks uint32) []byte {
	v.t.Helper()
	r := v.h.Handle(context.Background(), nvme.IOCommand{Opcode: 0x02, NSID: 1, SLBA: uint64(lba), NLB: blocks})
	if err := r.AsError(); err != nil {
		v.t.Fatalf("read of LBA %d: %v", lba, err)
	}
	return r.Data
}

func (v *sbVolume) mustBe(what string, lba, blocks uint32, fill byte) {
	v.t.Helper()
	got := v.mustRead(lba, blocks)
	for i := uint32(0); i < blocks; i++ {
		if !bytes.Equal(got[i*4096:(i+1)*4096], block(fill)) {
			v.t.Fatalf("%s: LBA %d starts with %#x, want %#x", what, lba+i, got[i*4096], fill)
		}
	}
}

// position is the log position after every write so far. It moves with each
// written block and with nothing else.
func (v *sbVolume) position() uint64 {
	v.t.Helper()
	n, err := v.s.Sync()
	if err != nil {
		v.t.Fatal(err)
	}
	return n
}

func (v *sbVolume) checkpoint() {
	v.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), sbWait)
	defer cancel()
	if _, err := v.p.CaptureVolume(ctx, "v1"); err != nil {
		v.t.Fatalf("checkpoint: %v", err)
	}
}

// published is one block as the current checkpoint has it in the store.
func (v *sbVolume) published(lba uint32) []byte {
	v.t.Helper()
	ctx := context.Background()
	h, found, err := v.f.Catalog.ReadHead(ctx, v.f.Ref)
	if err != nil || !found || h.Current == nil {
		v.t.Fatalf("no published checkpoint: found=%v err=%v", found, err)
	}
	st, err := v.f.Catalog.Store(v.f.Ref)
	if err != nil {
		v.t.Fatal(err)
	}
	r, err := layout.NewReader("/provider-test", v.f.Ref.Dir(), st.Fetch)
	if err != nil {
		v.t.Fatal(err)
	}
	img, err := r.Open(ctx, *h.Current)
	if err != nil {
		v.t.Fatal(err)
	}
	c, err := img.Chunk(ctx, uint64(lba/v.chunkBlocks))
	if err != nil {
		v.t.Fatal(err)
	}
	if c.Zero {
		return make([]byte, 4096)
	}
	off := int(lba%v.chunkBlocks) * 4096
	return c.Data[off : off+4096]
}

// storedChunks counts the chunk objects of the volume in the store.
func (v *sbVolume) storedChunks() int {
	v.t.Helper()
	ctx, pool := context.Background(), path.Join("/provider-test", v.f.Ref.Dir(), layout.PoolDir)
	shards, err := v.f.Filer.ListEntries(ctx, pool, "", "", 0)
	if err != nil {
		v.t.Fatal(err)
	}
	n := 0
	for _, d := range shards {
		objs, err := v.f.Filer.ListEntries(ctx, path.Join(pool, d.Name), "", "", 0)
		if err != nil {
			v.t.Fatal(err)
		}
		for _, o := range objs {
			if _, err := layout.ParseChunkName(o.Name); err == nil {
				n++
			}
		}
	}
	return n
}

func (v *sbVolume) clean() {
	v.t.Helper()
	err := v.remote.Clean(context.Background(), func(ctx context.Context, me layout.HolderID, session string) error {
		_, err := v.f.Catalog.RemoveUnreachableAll(ctx, v.f.Ref, me, session)
		return err
	})
	if err != nil {
		v.t.Fatalf("clean: %v", err)
	}
}

// discard sends one Dataset Management command whose
// ranges are its data (16 bytes each: attributes, length, start). The number of
// ranges is the length of the data. A command decoded in another form changes
// this function only.
func (v *sbVolume) discard(ranges ...sbRange) *nvme.StatusError {
	data := make([]byte, 16*len(ranges))
	for i, r := range ranges {
		binary.LittleEndian.PutUint32(data[16*i+4:], r.blocks)
		binary.LittleEndian.PutUint64(data[16*i+8:], r.lba)
	}
	return v.h.Handle(context.Background(), nvme.IOCommand{Opcode: sbDiscardOp, NSID: 1, Data: data}).AsError()
}

func sbMissing(err *nvme.StatusError) bool {
	return err != nil && err.SCT == nvme.SCTGeneric && err.SC == nvme.SCInvalidOpcode
}

// needDiscard skips a test that only the command can run.
func (v *sbVolume) needDiscard(willCheck string) {
	v.t.Helper()
	if sbMissing(v.discard(sbRange{0, 1})) { // a part of a chunk: changes nothing
		v.t.Skipf("cannot run yet: the discard command does not exist. It will check: %s", willCheck)
	}
}

type sbSender struct {
	name string
	send func(v *sbVolume, r sbRange) error
}

// sbSenders are the two ways zeros arrive; see the top of the file.
var sbSenders = []sbSender{
	{"zeros", func(v *sbVolume, r sbRange) error {
		cb := uint64(v.chunkBlocks)
		zeros := make([]byte, cb*4096)
		for c := (r.lba + cb - 1) / cb; (c+1)*cb <= r.lba+uint64(r.blocks); c++ {
			if err := v.write(uint32(c*cb), zeros); err != nil {
				return err
			}
		}
		return nil
	}},
	{"discard", func(v *sbVolume, r sbRange) error {
		if err := v.discard(r); err != nil {
			return fmt.Errorf("discard of %d blocks at LBA %d: %w", r.blocks, r.lba, err)
		}
		return nil
	}},
}

func sbEach(t *testing.T, willCheck string, body func(t *testing.T, need func(*sbVolume), send func(*sbVolume, sbRange) error)) {
	for _, s := range sbSenders {
		t.Run(s.name, func(t *testing.T) {
			body(t, func(v *sbVolume) {
				if s.name == "discard" {
					v.needDiscard(willCheck)
					v.byCommand = true
				}
			}, s.send)
		})
	}
}

// sbHold lets a hook park its first caller until release.
type sbHold struct {
	entered, gate chan struct{}
	in, out       sync.Once
}

func newSBHold(t *testing.T) *sbHold {
	h := &sbHold{entered: make(chan struct{}), gate: make(chan struct{})}
	t.Cleanup(h.release)
	return h
}
func (h *sbHold) release() { h.out.Do(func() { close(h.gate) }) }
func (h *sbHold) park(ctx context.Context) error {
	h.in.Do(func() { close(h.entered) })
	select {
	case <-h.gate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func sbSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(sbWait):
		t.Fatalf("%s: not within %v", what, sbWait)
	}
}

// A tree of 8 chunks is deleted and trimmed. The trimmed range starts
// and ends inside a chunk, so 6 chunks are whole: after the next checkpoint
// and a cleaning the store holds exactly 6 objects fewer, and the two chunks
// at the edges keep their bytes.
func TestSpaceBack_DeletedTreeLeavesTheStore(t *testing.T) {
	for _, s := range sbSenders {
		t.Run(s.name, func(t *testing.T) {
			v := sbFresh(t)
			const first, last = 2, 9 // chunks of the tree
			for c := uint32(first); c <= last; c++ {
				v.mustWrite(c*pcChunkBlocks, bytes.Repeat([]byte{byte(0x10 + c)}, pcChunkBlocks*4096))
			}
			v.mustFlush()
			v.checkpoint()
			v.clean()
			before := v.storedChunks()
			if before != last-first+1 {
				t.Fatalf("setup: the store holds %d chunk objects, want %d", before, last-first+1)
			}
			trim := sbRange{first*pcChunkBlocks + 4, (last-first+1)*pcChunkBlocks - 8}
			const whole = last - first - 1
			if err := s.send(v, trim); err != nil {
				t.Fatalf("the deleted files' space cannot be given back: %v", err)
			}
			v.mustFlush()
			v.checkpoint()
			v.clean()
			if after := v.storedChunks(); before-after != whole {
				t.Fatalf("the store holds %d chunk objects after the trim, %d before: %d fewer, want %d", after, before, before-after, whole)
			}
			v.mustBe("the first chunk, trimmed in part", first*pcChunkBlocks, pcChunkBlocks, 0x10+first)
			v.mustBe("the last chunk, trimmed in part", last*pcChunkBlocks, pcChunkBlocks, 0x10+last)
			v.mustBe("the whole chunks", (first+1)*pcChunkBlocks, whole*pcChunkBlocks, 0)
		})
	}
}

// The zeros arrive while a checkpoint uploads: that checkpoint
// publishes the old content, the next one zeros.
func TestSpaceBack_DuringACheckpoint(t *testing.T) {
	sbEach(t, "a discard during a checkpoint leaves the old content in that checkpoint and zeros in the next", func(t *testing.T, need func(*sbVolume), send func(*sbVolume, sbRange) error) {
		v := sbFresh(t)
		need(v)
		const chunks = pcBlocks / pcChunkBlocks
		for c := uint32(0); c < chunks; c++ {
			v.mustWrite(c*pcChunkBlocks, bytes.Repeat([]byte{byte(0x40 + c)}, pcChunkBlocks*4096))
		}
		v.mustFlush()
		hold := newSBHold(t)
		v.f.Blobs.PutHook = hold.park
		done := make(chan error, 1)
		go func() { _, err := v.p.CaptureVolume(context.Background(), "v1"); done <- err }()
		sbSignal(t, hold.entered, "the checkpoint's first upload")
		if err := send(v, sbRange{0, pcBlocks}); err != nil {
			t.Fatal(err)
		}
		v.mustBe("the guest, while the checkpoint runs", 0, pcBlocks, 0)
		select {
		case err := <-done:
			t.Fatalf("setup: the checkpoint ended before the zeros arrived: %v", err)
		default:
		}
		hold.release()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("the running checkpoint: %v", err)
			}
		case <-time.After(sbWait):
			t.Fatal("the running checkpoint did not end")
		}
		for c := uint32(0); c < chunks; c++ {
			if got := v.published(c * pcChunkBlocks); !bytes.Equal(got, block(byte(0x40+c))) {
				t.Fatalf("the running checkpoint published chunk %d as %#x, want its old content %#x", c, got[0], 0x40+c)
			}
		}
		v.checkpoint()
		for c := uint32(0); c < chunks; c++ {
			if got := v.published(c*pcChunkBlocks + 3); !bytes.Equal(got, block(0)) {
				t.Fatalf("the next checkpoint published chunk %d as %#x, want zeros", c, got[0])
			}
		}
	})
}

// sbImage is a volume whose chunks 2 (LBA 33) and 6 (LBA 100) are in the store.
func sbImage(t *testing.T, root string) *sbVolume {
	t.Helper()
	return sbOpen(t, seededHydrationLayout(t), root, v1View(), pcBlocks, pcChunkBlocks)
}

// The zeros arrive while the chunk is being fetched: the fetch ends
// later and does not bring the old bytes back, also not after a restart.
func TestSpaceBack_WhileTheChunkIsFetched(t *testing.T) {
	sbEach(t, "a discard of a chunk that is being fetched reads as zeros after the fetch and after a restart", func(t *testing.T, need func(*sbVolume), send func(*sbVolume, sbRange) error) {
		root := t.TempDir()
		v := sbImage(t, root)
		need(v)
		hold := newSBHold(t)
		v.f.Blobs.GetHook = func(ctx context.Context, _ string, b []byte) ([]byte, error) { return b, hold.park(ctx) }
		read := make(chan nvme.IOResult, 1)
		go func() {
			read <- v.h.Handle(context.Background(), nvme.IOCommand{Opcode: 0x02, NSID: 1, SLBA: 33, NLB: 1})
		}()
		sbSignal(t, hold.entered, "the fetch of chunk 2")
		sent := make(chan error, 1)
		go func() { sent <- send(v, sbRange{2 * pcChunkBlocks, pcChunkBlocks}) }()
		select {
		case err := <-sent:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(sbWait):
			t.Fatal("the zeros waited for the fetch")
		}
		hold.release()
		select {
		case r := <-read:
			if err := r.AsError(); err != nil {
				t.Fatalf("the read that began first: %v", err)
			}
			if !bytes.Equal(r.Data, block(0x33)) && !bytes.Equal(r.Data, block(0)) {
				t.Fatalf("the read that began first returned %#x, want the old block or zeros", r.Data[0])
			}
		case <-time.After(sbWait):
			t.Fatal("the read that began first did not end")
		}
		v.mustBe("after the fetch", 2*pcChunkBlocks, pcChunkBlocks, 0)
		v.mustFlush()
		if err := v.p.Close(); err != nil {
			t.Fatal(err)
		}
		again := sbOpen(t, v.f, root, v1View(), pcBlocks, pcChunkBlocks)
		again.mustBe("after a restart", 2*pcChunkBlocks, pcChunkBlocks, 0)
		again.mustBe("a chunk nobody trimmed", 100, 1, 0x64)
	})
}

// A discard of parts of chunks succeeds and does nothing: no byte
// changes, nothing is written, nothing is uploaded.
func TestSpaceBack_PartOfAChunkIsIgnored(t *testing.T) {
	v := sbFresh(t)
	v.needDiscard("a discard of a part of a chunk succeeds, changes no byte, writes no block and leaves nothing to upload")
	v.mustWrite(0, bytes.Repeat([]byte{0x77}, 4*pcChunkBlocks*4096))
	v.mustFlush()
	v.checkpoint()
	at, puts := v.position(), v.f.Blobs.Puts()
	for _, r := range []sbRange{
		{pcChunkBlocks + 1, pcChunkBlocks - 1}, // all but the first block
		{pcChunkBlocks, pcChunkBlocks - 1},     // all but the last
		{pcChunkBlocks + 3, 1},                 // one block
		{2*pcChunkBlocks - 4, 8},               // over a border, no whole chunk
		{pcChunkBlocks + 1, 2*pcChunkBlocks - 2},
	} {
		if err := v.discard(r); err != nil {
			t.Fatalf("discard %+v: %v; a part of a chunk is ignored, not refused", r, err)
		}
	}
	v.mustBe("trimmed in part", 0, 4*pcChunkBlocks, 0x77)
	if now := v.position(); now != at {
		t.Fatalf("the ignored parts wrote %d blocks", now-at)
	}
	v.checkpoint()
	if now := v.f.Blobs.Puts(); now != puts {
		t.Fatalf("the checkpoint after ignored parts uploaded %d objects", now-puts)
	}
}

// The first trim of an empty 100 GB volume writes no block and takes
// seconds. The volume file is sparse, which needs Linux.
func TestSpaceBack_TrimOfAnEmpty100GBVolume(t *testing.T) {
	const blocks, chunkBlocks = 100 << 30 / 4096, 1024
	const limit = 60 * time.Second
	sbFresh(t).needDiscard("a trim of an empty 100 GB volume writes no block and ends within " + limit.String())
	if runtime.GOOS != "linux" {
		t.Skip("a sparse 100 GB file needs Linux")
	}
	t.Setenv("SWBLOCK_ALLOCATION", "sparse")
	t.Cleanup(durable.SetRootFreeForTest(1 << 50)) // a create needs room for the full size
	v := sbOpen(t, testutil.NewLayoutFixture(t, "v1", blocks, chunkBlocks), t.TempDir(), v1View(), blocks, chunkBlocks)
	at, start := v.position(), time.Now()
	for lba := uint64(0); lba < blocks; lba += sbCommandSize / 4096 {
		if err := v.discard(sbRange{lba, sbCommandSize / 4096}); err != nil {
			t.Fatalf("discard at LBA %d: %v", lba, err)
		}
		if d := time.Since(start); d > limit {
			t.Fatalf("%v for the first %d of 100 GiB", d, (lba*4096)>>30)
		}
	}
	t.Logf("trim of an empty 100 GiB volume: %v", time.Since(start))
	if now := v.position(); now != at {
		t.Fatalf("the trim of an empty volume wrote %d blocks", now-at)
	}
}

// Writes run beside the zeros in one chunk, on neighbouring blocks and
// on the same block. A write answered before the zeros were sent is gone, one
// sent after their answer is there, one that ran beside them is there or gone,
// and every other block is zero.
//
//	full  the chunk has content.
//	skip  the chunk is known to be zero: it was trimmed and a checkpoint has
//	      seen it. In every third round a block is written before the zeros are
//	      sent, so the chunk is not known to be zero any more.
func TestSpaceBack_BesideWritesToTheSameChunk(t *testing.T) {
	sbEach(t, "writes beside a discard in one chunk, also when the chunk is known to be zero", func(t *testing.T, need func(*sbVolume), send func(*sbVolume, sbRange) error) {
		for _, start := range []string{"full", "skip"} {
			t.Run(start, func(t *testing.T) {
				v := sbFresh(t)
				need(v)
				const chunk, writers = 3 * pcChunkBlocks, 4
				for round := 0; round < 50; round++ {
					before := start == "full" || round%3 == 2 // a write answered before
					if start == "full" {
						v.mustWrite(chunk, bytes.Repeat([]byte{0xEE}, pcChunkBlocks*4096))
					} else {
						v.mustWrite(chunk, make([]byte, pcChunkBlocks*4096))
						v.mustWrite(0, block(byte(round+1))) // the checkpoint has something to say
						v.checkpoint()
					}
					if before {
						v.mustWrite(chunk+15, block(0xB1))
					} else if v.byCommand {
						at := v.position()
						if err := send(v, sbRange{chunk, pcChunkBlocks}); err != nil {
							t.Fatal(err)
						}
						if now := v.position(); now != at {
							t.Fatalf("round %d: setup: the chunk is not known to be zero: %d blocks written", round, now-at)
						}
					}
					var wg sync.WaitGroup
					errs := make(chan error, writers)
					gate := make(chan struct{})
					for w := uint32(0); w < writers; w++ {
						wg.Add(1)
						go func() { // blocks 0 to 3, each by its own writer
							defer wg.Done()
							<-gate
							errs <- v.write(chunk+w, block(byte(0xC0+w)))
						}()
					}
					close(gate)
					if err := send(v, sbRange{chunk, pcChunkBlocks}); err != nil {
						t.Fatal(err)
					}
					v.mustWrite(chunk+9, block(0xA9)) // sent after
					wg.Wait()
					close(errs)
					for err := range errs {
						if err != nil {
							t.Fatal(err)
						}
					}
					got := v.mustRead(chunk, pcChunkBlocks)
					for b := uint32(0); b < pcChunkBlocks; b++ {
						g := got[b*4096 : (b+1)*4096]
						switch {
						case b < writers && bytes.Equal(g, block(byte(0xC0+b))):
						case b == 9 && !bytes.Equal(g, block(0xA9)):
							t.Fatalf("round %d: block 9, written after the answer, reads %#x", round, g[0])
						case b != 9 && !bytes.Equal(g, block(0)):
							t.Fatalf("round %d: block %d reads %#x, want zero", round, b, g[0])
						}
					}
				}
			})
		}
	})
}

// mustDiscard trims chunk c and requires that it wrote blocks blocks: none for
// a chunk that is known to be zero, every block of it otherwise.
func (v *sbVolume) mustDiscard(what string, c, blocks uint32) {
	v.t.Helper()
	at := v.position()
	if err := v.discard(sbRange{uint64(c * pcChunkBlocks), pcChunkBlocks}); err != nil {
		v.t.Fatalf("discard of %s: %v", what, err)
	}
	if now := v.position(); now != at+uint64(blocks) {
		v.t.Fatalf("discard of %s wrote %d blocks, want %d", what, now-at, blocks)
	}
}

// The command never reads from the store. With the store unreachable
// it answers for a chunk the image does not have, and writes nothing; for one
// the image does not have but the guest has written since, and for one that is
// only in the store, and writes both. Nothing is fetched.
func TestSpaceBack_NeverFetches(t *testing.T) {
	v := sbImage(t, t.TempDir()) // the image has content in chunks 2 and 6
	v.needDiscard("with the store unreachable a discard answers and fetches nothing: a chunk that is known to be zero is skipped, one written since and one that is only in the store are written")
	v.f.Blobs.GetHook = func(context.Context, string, []byte) ([]byte, error) {
		v.gets.Add(1)
		return nil, errors.New("the store is unreachable")
	}
	v.mustDiscard("a chunk the image does not have", 1, 0)
	v.mustWrite(3*pcChunkBlocks+5, block(0x5D))
	v.mustDiscard("a chunk written since", 3, pcChunkBlocks)
	v.mustDiscard("a chunk that is only in the store", 2, pcChunkBlocks)
	for _, c := range []uint32{1, 2, 3} {
		v.mustBe("a trimmed chunk", c*pcChunkBlocks, pcChunkBlocks, 0)
	}
	if n := v.gets.Load(); n != 0 {
		t.Fatalf("%d fetches for a discard", n)
	}
}

// Trim, trim again, checkpoint, trim again. Until a checkpoint has
// seen the zeros a second trim writes them again: more log, no wrong byte.
// After it the chunk is known to be zero, until the next write.
func TestSpaceBack_TrimAgain(t *testing.T) {
	v := sbFresh(t)
	v.needDiscard("a second trim before the next checkpoint writes the zeros again, one after it writes nothing, and a write in between is trimmed")
	const c = 3
	v.mustWrite(0, block(0x11))
	v.mustWrite(c*pcChunkBlocks, bytes.Repeat([]byte{0xEE}, pcChunkBlocks*4096))
	v.checkpoint()
	v.clean()
	stored := v.storedChunks()
	zero := func(when string) {
		t.Helper()
		v.mustBe(when, c*pcChunkBlocks, pcChunkBlocks, 0)
	}
	v.mustDiscard("a chunk with content", c, pcChunkBlocks)
	zero("after the first trim")
	v.mustDiscard("the same chunk before a checkpoint", c, pcChunkBlocks)
	zero("after the second trim")
	v.checkpoint()
	v.clean()
	if n := v.storedChunks(); n != stored-1 {
		t.Fatalf("the store holds %d chunk objects after the checkpoint, %d before the trim, want one fewer", n, stored)
	}
	v.mustDiscard("the same chunk after a checkpoint", c, 0)
	zero("after the third trim")
	v.mustWrite(c*pcChunkBlocks+7, block(0x77))
	v.mustDiscard("the same chunk after a write", c, pcChunkBlocks)
	zero("after the fourth trim")
	v.checkpoint()
	v.mustBe("a chunk nobody trimmed", 0, 1, 0x11)
	if got := v.published(c*pcChunkBlocks + 7); !bytes.Equal(got, block(0)) {
		t.Fatalf("the last checkpoint has %#x in a trimmed block", got[0])
	}
}

// sbLeaseView is a view whose lease can end.
type sbLeaseView struct {
	*stubView
	ended atomic.Bool
}

func (v *sbLeaseView) LeaseLapsed() bool { return v.ended.Load() }

// A discard that writes nothing, because every chunk is skipped or
// because it holds no whole chunk, is still a command of this host: where a
// write is refused, it gets the same answer, never a success. Another holder
// may have written the chunk since.
func TestSpaceBack_AnIdleDiscardIsRefusedLikeAWrite(t *testing.T) {
	const chunk = 5
	for _, tc := range []struct {
		name string
		set  func(*testing.T, *sbVolume, *sbLeaseView)
	}{
		{"metadata-only path", func(_ *testing.T, v *sbVolume, _ *sbLeaseView) {
			v.h = nvme.NewIOHandler(nvme.HandlerConfig{Backend: v.b, BlockSize: 4096, VolumeSize: pcBlocks * 4096, MetadataOnly: true})
		}},
		{"closed", func(t *testing.T, v *sbVolume, _ *sbLeaseView) {
			if err := v.b.Close(); err != nil {
				t.Fatal(err)
			}
		}},
		{"stopped", func(t *testing.T, v *sbVolume, _ *sbLeaseView) {
			ctx, cancel := context.WithTimeout(context.Background(), sbWait)
			defer cancel()
			if err := durable.StopIOForTest(ctx, v.b, "test: stopped"); err != nil {
				t.Fatal(err)
			}
		}},
		{"not attached", func(_ *testing.T, v *sbVolume, _ *sbLeaseView) { durable.SetTestAttachPending(v.b) }},
		{"fenced", func(_ *testing.T, v *sbVolume, _ *sbLeaseView) {
			durable.SetTestChunkFenced(v.b, func() bool { return true })
		}},
		{"another holder by the view", func(_ *testing.T, _ *sbVolume, l *sbLeaseView) {
			l.set(healthyProj(frontend.Identity{VolumeID: "v1", ReplicaID: "r2", Epoch: 4, EndpointVersion: 1}))
		}},
		{"detached", func(t *testing.T, v *sbVolume, _ *sbLeaseView) {
			ctx, cancel := context.WithTimeout(context.Background(), sbWait)
			defer cancel()
			if _, _, err := v.p.DetachVolume(ctx, "v1"); err != nil {
				t.Fatal(err)
			}
		}},
		{"lease ended before", func(_ *testing.T, _ *sbVolume, l *sbLeaseView) { l.ended.Store(true) }},
		{"lease ends during the command", func(_ *testing.T, v *sbVolume, l *sbLeaseView) {
			durable.SetTestAfterGate(v.b, func() { l.ended.Store(true) }) // each command: admitted first
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			l := &sbLeaseView{stubView: v1View()}
			v := sbOpen(t, testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks), t.TempDir(), l, pcBlocks, pcChunkBlocks)
			missing := sbMissing(v.discard(sbRange{0, 1}))
			v.mustWrite(0, block(0x11))
			v.checkpoint()
			if !missing {
				v.mustDiscard("setup: a chunk that is known to be zero", chunk, 0)
			}
			tc.set(t, v, l)
			ended := l.ended.Load()
			w := v.h.Handle(context.Background(), nvme.IOCommand{Opcode: 0x01, NSID: 1, SLBA: chunk * pcChunkBlocks, NLB: 1, Data: block(0)}).AsError()
			if w == nil {
				t.Fatal("setup: a write is not refused here")
			}
			if missing {
				t.Skipf("cannot run yet: the discard command does not exist. It will check: a discard that writes nothing is answered like a write, here with sct=%#x sc=%#x", w.SCT, w.SC)
			}
			for what, r := range map[string]sbRange{
				"a discard whose chunk is known to be zero": {chunk * pcChunkBlocks, pcChunkBlocks},
				"a discard that holds no whole chunk":       {chunk*pcChunkBlocks + 1, 3},
			} {
				l.ended.Store(ended) // each command starts as the write did
				got := v.discard(r)
				if got == nil {
					t.Fatalf("%s was answered with success; a write gets sct=%#x sc=%#x (%s)", what, w.SCT, w.SC, w.Reason)
				}
				if got.SCT != w.SCT || got.SC != w.SC {
					t.Fatalf("%s got sct=%#x sc=%#x (%s), a write sct=%#x sc=%#x (%s)", what, got.SCT, got.SC, got.Reason, w.SCT, w.SC, w.Reason)
				}
			}
		})
	}
}

// A stop beside a discard of many chunks, half of them written and
// half skipped. The discard was admitted
// before the stop: it ends, with every chunk zero, and the stop waits for it.
// Neither waits for the other for ever, and nothing is written after the stop
// has returned.
func TestSpaceBack_AStopBesideADiscard(t *testing.T) {
	v := sbFresh(t)
	v.needDiscard("a discard of all chunks that was admitted before a stop ends with every chunk zero, the stop waits for it, and nothing is written after the stop has returned")
	v.mustWrite(0, block(0x11))
	v.checkpoint()
	const last = pcBlocks/pcChunkBlocks - 1
	v.mustDiscard("setup: a chunk that is known to be zero", last, 0)
	for c := uint32(0); c < last; c += 2 {
		v.mustWrite(c*pcChunkBlocks, bytes.Repeat([]byte{0xEE}, pcChunkBlocks*4096))
	}
	type stopped struct {
		err  error
		next uint64
	}
	stop := make(chan stopped, 1)
	durable.SetTestAfterGate(v.b, sync.OnceFunc(func() { // the discard is admitted
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), sbWait)
			defer cancel()
			err := durable.StopIOForTest(ctx, v.b, "test: stop beside a discard")
			stop <- stopped{err, v.s.NextLSN()}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), sbWait)
		defer cancel()
		if err := waits.Poll(ctx, "the stop closes the door", time.Millisecond, func(context.Context) (bool, error) {
			return !durable.StopFlipAt(v.b).IsZero(), nil
		}); err != nil {
			t.Error(err)
		}
		if err := waits.Absent(ctx, "the stop waits for the discard", 20*time.Millisecond, func() bool { return len(stop) > 0 }); err != nil {
			t.Error(err)
		}
	}))
	answer := make(chan error, 1)
	go func() {
		if err := v.discard(sbRange{0, pcBlocks}); err != nil {
			answer <- err
			return
		}
		answer <- nil
	}()
	select {
	case err := <-answer:
		if err != nil {
			t.Errorf("the discard, admitted before the stop: %v", err)
		}
	case <-time.After(2 * sbWait):
		t.Fatal("the discard and the stop wait for each other")
	}
	r := <-stop
	if r.err != nil {
		t.Fatalf("stop: %v", r.err)
	}
	if n := v.s.NextLSN(); n != r.next {
		t.Errorf("%d blocks were written after the stop had returned", n-r.next)
	}
	for lba := uint32(0); lba < pcBlocks; lba++ {
		got, err := v.s.Read(lba)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, block(0)) {
			t.Fatalf("block %d reads %#x after the discard", lba, got[0])
		}
	}
}

// A bad range among good ones, or a total above the limit of one
// command, is refused as a whole: nothing is written.
func TestSpaceBack_ABadRangeWritesNothing(t *testing.T) {
	const blocks, chunkBlocks = 4 * sbCommandSize / 4096, 1024
	sbFresh(t).needDiscard("a command with one bad range, or above the size limit, is refused for that reason and writes nothing")
	v := sbOpen(t, testutil.NewLayoutFixture(t, "v1", blocks, chunkBlocks), t.TempDir(), v1View(), blocks, chunkBlocks)
	v.mustWrite(0, bytes.Repeat([]byte{0x5A}, chunkBlocks*4096))
	v.mustWrite(blocks-chunkBlocks, bytes.Repeat([]byte{0x5B}, chunkBlocks*4096))
	at := v.position()
	good := sbRange{0, chunkBlocks}
	for _, c := range []struct {
		name   string
		ranges []sbRange
	}{
		{"past the end", []sbRange{good, {blocks - chunkBlocks, chunkBlocks + 1}}},
		{"starts past the end", []sbRange{good, {blocks, chunkBlocks}}},
		{"start and length overflow", []sbRange{good, {^uint64(0) - 1, chunkBlocks}}},
		{"one range above the limit", []sbRange{{0, sbCommandSize/4096 + chunkBlocks}}},
		{"all ranges together above the limit", []sbRange{good, {chunkBlocks, sbCommandSize / 4096}}},
	} {
		err := v.discard(c.ranges...)
		if err == nil {
			t.Fatalf("%s: accepted", c.name)
		}
		if err.SCT != nvme.SCTGeneric || (err.SC != nvme.SCLBAOutOfRange && err.SC != nvme.SCInvalidField) {
			t.Fatalf("%s: refused with %v, want LBA Out of Range or Invalid Field", c.name, err)
		}
		if now := v.position(); now != at {
			t.Fatalf("%s: refused, but %d blocks were written", c.name, now-at)
		}
	}
	v.mustBe("the good range", 0, chunkBlocks, 0x5A)
	v.mustBe("the last chunk", blocks-chunkBlocks, chunkBlocks, 0x5B)
}

// Without the switch a volume has no discard: the command is unknown, and a
// host is told of none.
func TestSpaceBack_OffByDefault(t *testing.T) {
	v := sbOpenWith(t, testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks), t.TempDir(), v1View(), pcBlocks, pcChunkBlocks, func(*durable.ProviderConfig) {})
	if err := v.discard(sbRange{0, pcChunkBlocks}); !sbMissing(err) {
		t.Errorf("a discard without the switch: %v, want an unknown command", err)
	}
	if unit := v.b.(frontend.Discarder).DiscardUnit(); unit != 0 {
		t.Errorf("a discard unit of %d bytes without the switch", unit)
	}
}
