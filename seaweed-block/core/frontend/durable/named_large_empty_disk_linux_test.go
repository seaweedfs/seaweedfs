//go:build linux

package durable

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

const gib = uint64(1) << 30

// largeSizes: 256 GiB is the largest size of the first map format; the sizes
// above it need the second one. 1 TiB is the largest volume that is created.
var largeSizes = []uint64{256 * gib, 257 * gib, 1024 * gib}

// largeVolume is one named volume in one store, with the product's chunk size.
// Its hosts have sparse files: they take only what is written.
type largeVolume struct {
	t    *testing.T
	ctx  context.Context
	f    *largeFiler
	cat  *chunkstore.BCatalog
	ref  chunkstore.VolumeRef
	size uint64
	want map[int64][]byte // every block that is compared, by its offset
}

// largeFiler tells onRecord of every record write before it is made.
type largeFiler struct {
	*openAtFiler
	onRecord func()
}

func (f *largeFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if f.onRecord != nil && isRecordEntry(dir, e.GetName()) {
		f.onRecord()
	}
	return f.openAtFiler.UpdateEntry(ctx, dir, e, expected)
}

func newLargeVolume(t *testing.T, size uint64) *largeVolume {
	t.Helper()
	return newLargeVolumeWithin(t, size, 5*time.Minute)
}

func newLargeVolumeWithin(t *testing.T, size uint64, limit time.Duration) *largeVolume {
	t.Helper()
	t.Setenv("SWBLOCK_ALLOCATION", "sparse")
	t.Cleanup(SetRootFreeForTest(1 << 50)) // a create needs room for the full size
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	t.Cleanup(cancel)
	f := &largeFiler{openAtFiler: &openAtFiler{MemFiler: chunkstore.NewMemFiler()}}
	cat, err := chunkstore.NewBCatalog(f, &kzLayoutBlobs{b: map[string][]byte{}}, "/large")
	if err != nil {
		t.Fatal(err)
	}
	created, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: size, BlockSize: 4096, ChunkBytes: DefaultChunkBlocks * 4096})
	if err != nil {
		t.Fatal(err)
	}
	last := int64(size) - 4096
	return &largeVolume{t: t, ctx: ctx, f: f, cat: cat, ref: created.Ref, size: size,
		want: map[int64][]byte{4096: make([]byte, 4096), last - 4096: make([]byte, 4096)}}
}

func (v *largeVolume) last() int64 { return int64(v.size) - 4096 }

func (v *largeVolume) record() layout.Head {
	v.t.Helper()
	h, found, err := v.cat.ReadHead(v.ctx, v.ref)
	if err != nil || !found {
		v.t.Fatalf("the record of %s: found %t, %v", v.ref.Name, found, err)
	}
	return h
}

// at is the record's exact version now.
func (v *largeVolume) at() layout.At {
	v.t.Helper()
	h := v.record()
	return layout.At{VolumeID: h.VolumeID, Gen: h.Gen}
}

// host is a host with no master over root, its storage open, no volume taken.
func (v *largeVolume) host(root, holder string) *DurableProvider {
	v.t.Helper()
	p := openAtProviderBlocks(v.t, root, v.cat, v.ref, holder, noMaster, uint32(v.size/4096))
	p.cfg.ChunkBlocks = DefaultChunkBlocks
	if _, err := p.EnsureStorage("v1"); err != nil {
		v.t.Fatal(err)
	}
	return p
}

// opened is a host that has claimed the volume at at.
func (v *largeVolume) opened(what, root, holder string, at layout.At) *DurableProvider {
	v.t.Helper()
	p := v.host(root, holder)
	if err := p.OpenAt(v.ctx, "v1", at); err != nil {
		v.t.Fatalf("%s: %v", what, err)
	}
	return p
}

func (v *largeVolume) write(p *DurableProvider, off int64, fill byte) {
	v.t.Helper()
	data := bytes.Repeat([]byte{fill}, 4096)
	if _, err := p.Backend("v1").Write(v.ctx, off, data); err != nil {
		v.t.Fatalf("a write at %d: %v", off, err)
	}
	if err := p.Backend("v1").Sync(v.ctx); err != nil {
		v.t.Fatalf("a flush after the write at %d: %v", off, err)
	}
	v.want[off] = data
}

func (v *largeVolume) cut(p *DurableProvider) {
	v.t.Helper()
	again := time.NewTicker(50 * time.Millisecond)
	defer again.Stop()
	for {
		_, err := p.CutVolume(v.ctx, "v1", 0)
		if err == nil {
			return
		}
		var comparing *storage.ErrUpgradePassInProgress
		if !errors.As(err, &comparing) { // it is refused while an opened copy is still compared
			v.t.Fatalf("a checkpoint: %v", err)
		}
		select {
		case <-again.C:
		case <-v.ctx.Done():
			v.t.Fatalf("a checkpoint: %v", err)
		}
	}
}

// reads compares every block of want.
func (v *largeVolume) reads(p *DurableProvider, what string) {
	v.t.Helper()
	for off, data := range v.want {
		got := make([]byte, 4096)
		if _, err := p.Backend("v1").Read(v.ctx, off, got); err != nil {
			v.t.Fatalf("%s: a read at %d: %v", what, off, err)
		}
		if !bytes.Equal(got, data) {
			v.t.Fatalf("%s: the block at %d reads %#x...; want %#x...", what, off, got[0], data[0])
		}
	}
}

func (v *largeVolume) detach(p *DurableProvider) {
	v.t.Helper()
	if _, _, err := p.DetachVolumePlain(v.ctx, "v1"); err != nil {
		v.t.Fatalf("a detach: %v", err)
	}
	_ = p.Close()
	if h := v.record(); h.State != layout.StateDetached || h.Position == 0 {
		v.t.Fatalf("after the detach the record is %s at position %d; want detached with a position", layout.StateName(h.State), h.Position)
	}
}

// firstTaken opens the volume on a host whose copy was never marked: at its
// record write the copy is still not marked (its map is in the first format),
// and once it is open, before any write, it is (the second format).
func (v *largeVolume) firstTaken(what string, p *DurableProvider, open func(*DurableProvider) error) {
	v.t.Helper()
	writes, early := 0, false
	v.f.onRecord = func() { writes++; early = early || localMarked(v.t, p) }
	err := open(p)
	v.f.onRecord = nil
	if err != nil {
		v.t.Fatalf("%s: %v", what, err)
	}
	if writes != 1 || early || !localMarked(v.t, p) {
		v.t.Fatalf("%s: %d record writes, the copy marked at one %t, after the opening %t; want one, false, true", what, writes, early, localMarked(v.t, p))
	}
}

func (v *largeVolume) heldBy(holder string, position uint64) {
	v.t.Helper()
	if h := v.record(); h.State != layout.StateLive || h.Holder != holder || h.Position != position {
		v.t.Fatalf("the record: %s, held by %q, position %d; want live, %s, %d", layout.StateName(h.State), h.Holder, h.Position, holder, position)
	}
}

// stays: the volume that p opened on an empty disk reads the record's blocks,
// takes a write, and opens again on the same disk with the same arguments. It
// returns the host that then serves it.
func (v *largeVolume) stays(p *DurableProvider, root string, open func(*DurableProvider) error) *DurableProvider {
	v.t.Helper()
	v.reads(p, "after the opening")
	v.write(p, v.last()-4096, 0x31)
	// A close may find its last map superseded (what it would write is already
	// in the log); any other error is one.
	if err := p.Close(); err != nil && !errors.Is(err, storage.ErrMapCoverageStale) {
		v.t.Fatalf("a stop: %v", err)
	}
	p = v.host(root, "srv-t")
	if err := open(p); err != nil {
		v.t.Fatalf("the same disk again: %v", err)
	}
	v.reads(p, "on the same disk again")
	return p
}

// goesOn is stays, then a checkpoint, a detach, and the opening on one more
// empty disk with every block in place. (A copy that an earlier process had
// brought to the position is compared as a whole before its first checkpoint:
// minutes at these sizes. Its tests end with stays.)
func (v *largeVolume) goesOn(p *DurableProvider, root string, open func(*DurableProvider) error) {
	v.t.Helper()
	p = v.stays(p, root, open)
	v.cut(p)
	v.write(p, 4096, 0x32)
	v.detach(p)
	position := v.record().Position
	p = v.opened("the opening on one more empty disk", v.t.TempDir(), "srv-u", v.at())
	v.heldBy("srv-u", position)
	v.reads(p, "on one more empty disk")
}

// seedsOf counts the positions that copies are seeded at.
func seedsOf(t *testing.T) *[]uint64 {
	t.Helper()
	seeds, orig := []uint64{}, seedTargetCopy
	seedTargetCopy = func(ws *storage.WALStore, p uint64) error {
		seeds = append(seeds, p)
		return orig(ws, p)
	}
	t.Cleanup(func() { seedTargetCopy = orig })
	return &seeds
}

// Every size that can be created opens on an empty disk: by a claim after a
// detach, by a restore after the host was lost, and by the first start of a
// volume made from an image.
func TestNamedVolumeOfEverySizeOpensOnAnEmptyDisk(t *testing.T) {
	for _, size := range largeSizes {
		t.Run(fmt.Sprintf("%d GiB/claim after a detach", size/gib), func(t *testing.T) {
			v := newLargeVolume(t, size)
			a := v.opened("setup: the first start", t.TempDir(), "srv-a", v.at())
			v.write(a, 0, 0x5a)
			v.write(a, v.last(), 0xe7)
			v.detach(a)
			at, position, root := v.at(), v.record().Position, t.TempDir()
			open := func(p *DurableProvider) error { return p.OpenAt(v.ctx, "v1", at) }
			p := v.host(root, "srv-t")
			v.firstTaken("the claim on an empty disk", p, open)
			v.heldBy("srv-t", position)
			v.goesOn(p, root, open)
		})
		t.Run(fmt.Sprintf("%d GiB/restore after a lost host", size/gib), func(t *testing.T) {
			v := newLargeVolume(t, size)
			a := v.opened("setup: the first start", t.TempDir(), "srv-a", v.at())
			v.write(a, 0, 0x5a)
			v.write(a, v.last(), 0xe7)
			v.cut(a)
			v.write(a, 8192, 0x99) // after the checkpoint: a restore gives it up
			v.want[8192] = make([]byte, 4096)
			_ = a.Close() // no detach: the record stays live
			h, root := v.record(), t.TempDir()
			if h.State != layout.StateLive || h.Position == 0 {
				t.Fatalf("setup: the record is %s at position %d; want live with a position", layout.StateName(h.State), h.Position)
			}
			r := layout.Restore{At: v.at(), History: h.History(), OldHolder: h.Holder, Fenced: layout.FencedOff}
			open := func(p *DurableProvider) error { return p.RecoverAt(v.ctx, "v1", r) }
			p := v.host(root, "srv-t")
			v.firstTaken("the restore on an empty disk", p, open)
			v.heldBy("srv-t", h.Position)
			v.goesOn(p, root, open)
		})
		t.Run(fmt.Sprintf("%d GiB/start from an image", size/gib), func(t *testing.T) {
			v := newLargeVolume(t, size)
			a := v.opened("setup: the first start", t.TempDir(), "srv-a", v.at())
			v.write(a, 0, 0x5a)
			v.write(a, v.last(), 0xe7)
			v.detach(a)
			if _, err := v.cat.PublishNamed(v.ctx, v.ref, v.at()); err != nil {
				t.Fatalf("setup: the publish: %v", err)
			}
			image, dir := v.ref, path.Join("/large", v.ref.Dir())
			record, tree := v.record(), storeTree(t, v.f, dir)
			started, err := v.cat.StartNamedFrom(v.ctx, "w", "v1")
			if err != nil || started.Outcome != chunkstore.NamedCreated {
				t.Fatalf("setup: the volume from the image: %s, %v", started.Outcome, err)
			}
			v.ref = started.Ref
			at, position, root := v.at(), v.record().Position, t.TempDir()
			open := func(p *DurableProvider) error { return p.OpenAt(v.ctx, "v1", at) }
			p := v.host(root, "srv-t")
			v.firstTaken("the first start on an empty disk", p, open)
			v.heldBy("srv-t", position)
			v.goesOn(p, root, open)
			v.ref = image
			if after := v.record(); after.Gen != record.Gen || after.State != record.State || after.Position != record.Position {
				t.Fatalf("the image's record moved: %+v; before %+v", after, record)
			}
			if len(tree) == 0 || !sameTree(tree, storeTree(t, v.f, dir)) {
				t.Fatalf("an entry of the image (%d) changed, went or came", len(tree))
			}
		})
	}
}

// stoppedBeforeItsClaim: a host brings its empty copy under root to the
// record's position and stops before its claim. It returns the next host over
// root, which has not claimed the volume.
func (v *largeVolume) stoppedBeforeItsClaim(root string) *DurableProvider {
	v.t.Helper()
	stopped, first, seed := errors.New("the host stops before its claim"), v.record(), seedTargetCopy
	seedTargetCopy = func(ws *storage.WALStore, p uint64) error { return errors.Join(seed(ws, p), stopped) }
	before := sentCount(v.f.openAtFiler)
	p := v.host(root, "srv-t")
	err := p.OpenAt(v.ctx, "v1", v.at())
	seedTargetCopy = seed
	if !errors.Is(err, stopped) || sentCount(v.f.openAtFiler) != before {
		v.t.Fatalf("setup: the opening that stops: %v, %d record writes; want a stop and none", err, sentCount(v.f.openAtFiler)-before)
	}
	_ = p.Close()
	p = v.host(root, "srv-t")
	ws := p.volumes["v1"].storage.(*storage.WALStore)
	if position, _, _ := ws.Boundaries(); position != first.Position || !localFresh(v.t, p) || localMarked(v.t, p) {
		v.t.Fatalf("the stopped copy is at %d, fresh %t, marked %t; want %d, fresh, not marked (%v)", position, localFresh(v.t, p), localMarked(v.t, p), first.Position, err)
	}
	return p
}

// A host stops after its empty copy was brought to the record's position and
// before its claim. The same command opens the volume with one claim and
// brings the copy nowhere again; if the volume was opened elsewhere and
// detached at a later position in between, the copy is brought there first.
func TestNamedLargeVolumeOpensAfterAStopBeforeItsClaim(t *testing.T) {
	for _, size := range largeSizes {
		for _, moved := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d GiB/opened elsewhere in between %t", size/gib, moved), func(t *testing.T) {
				v := newLargeVolume(t, size)
				a := v.opened("setup: the first start", t.TempDir(), "srv-a", v.at())
				v.write(a, 0, 0x5a)
				v.write(a, v.last(), 0xe7)
				v.detach(a)
				seeds := seedsOf(t)
				root := t.TempDir()
				p := v.stoppedBeforeItsClaim(root)
				want := 1
				if moved {
					q := v.opened("setup: the opening elsewhere", t.TempDir(), "srv-u", v.at())
					v.write(q, 8192, 0x77)
					v.detach(q)
					want = 3 // this copy, the one elsewhere, this one again
				}
				at, h := v.at(), v.record()
				before := sentCount(v.f.openAtFiler)
				if err := p.OpenAt(v.ctx, "v1", at); err != nil {
					t.Fatalf("the same command again: %v", err)
				}
				if n := sentCount(v.f.openAtFiler) - before; n != 1 || v.record().Epoch != h.Epoch+1 {
					t.Fatalf("%d record writes, epoch %d after %d; want one claim", n, v.record().Epoch, h.Epoch)
				}
				if len(*seeds) != want || (*seeds)[want-1] != h.Position {
					t.Fatalf("copies were brought to %v; want %d, the last to %d", *seeds, want, h.Position)
				}
				v.heldBy("srv-t", h.Position)
				v.stays(p, root, func(p *DurableProvider) error { return p.OpenAt(v.ctx, "v1", at) })
			})
		}
	}
}

// The claim landed and its answer was lost: the same command opens the volume
// on the same disk, which is at the record's position already.
func TestNamedLargeVolumeOpensAfterItsClaimsAnswerWasLost(t *testing.T) {
	for _, size := range largeSizes {
		t.Run(fmt.Sprintf("%d GiB", size/gib), func(t *testing.T) {
			v := newLargeVolume(t, size)
			a := v.opened("setup: the first start", t.TempDir(), "srv-a", v.at())
			v.write(a, 0, 0x5a)
			v.write(a, v.last(), 0xe7)
			v.detach(a)
			seeds := seedsOf(t)
			at, position, root := v.at(), v.record().Position, t.TempDir()
			v.f.armed.Store(true)
			p := v.host(root, "srv-t")
			if err := p.OpenAt(v.ctx, "v1", at); !errors.Is(err, ErrOpeningStopped) {
				t.Fatalf("the claim whose answer is lost: %v; want the process stopped", err)
			}
			_ = p.Close()
			v.heldBy("srv-t", position)
			open := func(p *DurableProvider) error { return p.OpenAt(v.ctx, "v1", at) }
			p = v.host(root, "srv-t")
			if err := open(p); err != nil {
				t.Fatalf("the same command again: %v", err)
			}
			if len(*seeds) != 1 || (*seeds)[0] != position {
				t.Fatalf("copies were brought to %v; want one, to %d", *seeds, position)
			}
			v.stays(p, root, open)
		})
	}
}

// failMapWrites makes every later write of this process to the map's file
// under root fail as file with flags does. (A full disk fails the write; no
// file made without root lets the sync pass and has no space for a write.)
func failMapWrites(t *testing.T, root, file string, flags int) {
	t.Helper()
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range fds {
		link, err := os.Readlink("/proc/self/fd/" + e.Name())
		if err != nil || filepath.Ext(link) != ".chunkmap" {
			continue
		}
		if rel, err := filepath.Rel(root, link); err != nil || !filepath.IsLocal(rel) {
			continue
		}
		fd, err := strconv.Atoi(e.Name())
		if err != nil {
			t.Fatal(err)
		}
		if file == "" {
			file = link
		}
		with, err := os.OpenFile(file, flags, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := syscall.Dup3(int(with.Fd()), fd, syscall.O_CLOEXEC); err != nil {
			t.Fatal(err)
		}
		_ = with.Close()
		n++
	}
	if n != 1 {
		t.Fatalf("setup: %d open map files under %s; want 1", n, root)
	}
}

// The empty copy cannot be brought to the record's position: its disk is full,
// or a write fails. No claim is sent and the record is the same byte for byte;
// the same command on the same disk opens the volume once writes work again.
func TestNamedLargeVolumeOpensAfterItsMapWriteFailed(t *testing.T) {
	for _, size := range largeSizes {
		for _, c := range []struct {
			name, file string
			flags      int
			want       error
		}{
			{"a failed sync", "/dev/full", os.O_RDWR, syscall.EINVAL},
			{"a failed write", "", os.O_RDONLY, syscall.EBADF},
		} {
			t.Run(fmt.Sprintf("%d GiB/%s", size/gib, c.name), func(t *testing.T) {
				v := newLargeVolume(t, size)
				a := v.opened("setup: the first start", t.TempDir(), "srv-a", v.at())
				v.write(a, 0, 0x5a)
				v.write(a, v.last(), 0xe7)
				v.detach(a)
				at, position, root := v.at(), v.record().Position, t.TempDir()
				names := "/large/" + layout.NamedRecordDir
				record, sent := storeTree(t, v.f, names), sentCount(v.f.openAtFiler)
				open := func(p *DurableProvider) error { return p.OpenAt(v.ctx, "v1", at) }
				p := v.host(root, "srv-t")
				failMapWrites(t, root, c.file, c.flags)
				if err := open(p); !errors.Is(err, c.want) {
					t.Fatalf("the opening while writes fail: %v; want %v", err, c.want)
				}
				if n := sentCount(v.f.openAtFiler) - sent; n != 0 || len(record) == 0 || !sameTree(record, storeTree(t, v.f, names)) {
					t.Fatalf("the opening that failed made %d record writes (%d records); want none and the same bytes", n, len(record))
				}
				_ = p.Close()
				p = v.host(root, "srv-t")
				ws := p.volumes["v1"].storage.(*storage.WALStore)
				if at, _, _ := ws.Boundaries(); at != 0 || !localFresh(t, p) || localMarked(t, p) {
					t.Fatalf("the copy after the failure is at %d, fresh %t, marked %t; want 0, fresh, not marked", at, localFresh(t, p), localMarked(t, p))
				}
				v.firstTaken("the same command again", p, open)
				v.heldBy("srv-t", position)
				v.stays(p, root, open)
			})
		}
	}
}

// A copy that an earlier process of the host brought to the position is
// compared as a whole before its first checkpoint. The volume can leave that
// disk afterwards: it makes a checkpoint, is detached, and opens on another
// empty disk with every block in place. (About 8 minutes: only on request.)
func TestNamedLargeVolumeLeavesTheDiskOfAStoppedOpening(t *testing.T) {
	if os.Getenv("SWBLOCK_LARGE_COMPARE") != "1" {
		t.Skip("compares 257 GiB, about 8 minutes: set SWBLOCK_LARGE_COMPARE=1")
	}
	v := newLargeVolumeWithin(t, 257*gib, 25*time.Minute)
	a := v.opened("setup: the first start", t.TempDir(), "srv-a", v.at())
	v.write(a, 0, 0x5a)
	v.write(a, v.last(), 0xe7)
	v.detach(a)
	at, root := v.at(), t.TempDir()
	p := v.stoppedBeforeItsClaim(root)
	open := func(p *DurableProvider) error { return p.OpenAt(v.ctx, "v1", at) }
	if err := open(p); err != nil {
		t.Fatalf("the same command again: %v", err)
	}
	began := time.Now()
	v.goesOn(p, root, open)
	t.Logf("from the opening to every block on another disk: %s", time.Since(began).Round(time.Second))
}
