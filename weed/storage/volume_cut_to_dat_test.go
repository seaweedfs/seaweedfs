package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// tear stops our server, changes the files of our replica, and starts it again.
// It then is to be read-only.
func (c *catchUpTest) tear(change func(dat, idx string)) {
	c.Helper()
	dir, dat, idx := c.ours.dir, c.ours.FileName(".dat"), c.ours.FileName(".idx")
	c.ours.Close()
	change(dat, idx)
	if c.ours = c.load(dir); !c.ours.IsReadOnly() {
		c.Fatal("loaded writable, nothing to test")
	}
}

// failCopy mounts our replica again as after a copy that failed to replace it.
func (c *catchUpTest) failCopy() {
	c.Helper()
	noWriteOrDelete, noWriteCanDelete, _, _ := c.ours.StopWrites()
	dir := c.ours.dir
	c.ours.Close()
	c.ours = c.load(dir)
	c.ours.RestoreMarks(noWriteOrDelete, noWriteCanDelete)
}

func (c *catchUpTest) expectCut(rows int64, readOnly bool) {
	c.Helper()
	if cut, err := c.ours.CutIndexToDat(); cut != rows || err != nil || c.ours.IsReadOnly() != readOnly {
		c.Fatalf("cut %d rows, %v, read-only %v; want %d, read-only %v", cut, err, c.ours.IsReadOnly(), rows, readOnly)
	}
}

// resize cuts a file, or has it end in zeros.
func resize(file string, size int64) {
	if err := os.Truncate(file, size); err != nil {
		panic(err)
	}
}

func overwrite(file string, at int64, with byte) {
	f, _ := os.OpenFile(file, os.O_WRONLY, 0644)
	defer f.Close()
	if _, err := f.WriteAt([]byte{with}, at); err != nil {
		panic(err)
	}
}

func tornRecord(dat, _ string) {
	stat, _ := os.Stat(dat)
	resize(dat, stat.Size()-8)
}

func TestCutIndexToDat(t *testing.T) {
	const records, row = 6, types.NeedleMapEntrySize
	for _, test := range []struct {
		name string
		// The .dat has that many records and bytes of the next, then zeros up to its
		// size after the last one and more than that. It ends without any if more is
		// noZeros.
		whole      int
		into, more int64
		idx, zeros int64 // bytes left of the .idx, and zeros after that
		cut        int64
	}{
		{"rows past the end", 3, 0, noZeros, 6 * row, 0, 3},
		{"rows past the end, within a record", 3, 20, noZeros, 6 * row, 0, 3},
		{"nothing but the superblock", 0, 0, noZeros, 6 * row, 0, 6},
		{"no rows for the zeros", 4, 0, 0, 4 * row, 0, 0},
		{"rows for the zeros", 4, 0, 0, 6 * row, 0, 2},
		{"rows for the zeros and past the end", 4, 0, -30, 6 * row, 0, 2},
		{"rows for some of the zeros", 3, 0, 0, 4 * row, 0, 1},
		{"fewer rows than records before the zeros", 4, 0, 0, 2 * row, 0, 0},
		{"no rows for the records before the zeros", 4, 0, 0, 0, 0, 0},
		{"zeros from within a record", 4, 20, 0, 6 * row, 0, 2},
		{"zeros from within a record, without rows", 4, 20, 0, 4 * row, 0, 0},
		{"more zeros than the records had", 6, 0, 4096, 6 * row, 0, 0},
		{"nothing but zeros after the superblock", 0, 0, 0, 6 * row, 0, 6},
		{"both end in zeros", 4, 0, 0, 4 * row, 2 * row, 2},
		{"both end in zeros, within a row", 4, 0, 0, 5*row + 5, row - 5, 2},
	} {
		for kindName, kind := range map[string]NeedleMapKind{"memory": NeedleMapInMemory, "leveldb": NeedleMapLevelDb} {
			t.Run(test.name+"/"+kindName, func(t *testing.T) {
				c := newCatchUpTest(t, kind, "")
				size, _, _ := c.ours.DataBackend.GetStat()
				ends, times := []int64{size}, []uint64{0}
				for i := range records {
					both := []*Volume{c.ours, c.theirs}
					switch i {
					case 2, 4: // needles 1 and 2
						c.delete(types.NeedleId(i/2), both...)
					default:
						c.write(types.NeedleId(i+1), "some data", both...)
					}
					size, _, _ = c.ours.DataBackend.GetStat()
					ends, times = append(ends, size), append(times, c.ours.lastAppendAtNs)
				}
				c.tear(func(dat, idx string) {
					resize(dat, ends[test.whole]+test.into)
					if test.more != noZeros {
						resize(dat, ends[records]+test.more)
					}
					resize(idx, test.idx)
					resize(idx, test.idx+test.zeros)
				})
				if at, want := c.ours.LastAppendAtNs(), times[min(test.whole, int(test.idx/row))]; at != want {
					t.Errorf("the newest record is from %d, want %d", at, want)
				}
				c.expectCut(test.cut, false)

				written, deleted := 0, 0
				if test.idx <= 2*row {
					deleted++ // a load makes a needle without data of a delete that has no row
				}
				for i := test.whole; i < records; i++ {
					switch {
					case i == 3 || i == 5:
						written++
					case i == 2 && test.whole > 0 || i == 4 && test.whole > 1:
						deleted++
					}
				}
				c.catchUp = &CatchUp{Volume: c.ours}
				for range 2 {
					if err := c.apply(c.begin()); err != nil {
						t.Fatal(err)
					}
					c.expectDone(written, deleted, 0)
					if c.ours.IsReadOnly() {
						t.Error("read-only after a restart")
					}
					c.expect(4, "some data")
					c.expect(6, "some data")
					c.expect(1, "gone")
					c.expect(2, "gone")
					c.catchUp, written, deleted = nil, 0, 0 // begin starts our server again
				}
			})
		}
	}
}

const noZeros = -1 << 20

func TestCutIndexToDatManyRows(t *testing.T) {
	for _, test := range []struct {
		kind       NeedleMapKind
		whole, cut types.NeedleId
	}{
		{NeedleMapInMemory, 1, 3000},
		{NeedleMapLevelDb, watermarkBatchSize, 1}, // so many rows are not read again if a database is there
	} {
		c := newCatchUpTest(t, test.kind, "")
		var size int64
		for id := range test.whole + test.cut {
			if id == test.whole {
				size, _, _ = c.ours.DataBackend.GetStat()
			}
			c.write(id+1, "some data", c.ours)
		}
		c.tear(func(dat, _ string) { resize(dat, size) })
		c.expectCut(int64(test.cut), false)
		c.expect(test.whole, "some data")
		if _, found := c.ours.nm.Get(test.whole + 1); found {
			t.Error("the needle map still has a needle that was cut")
		}
	}
}

// Whole records may end in zeros themselves, whatever their size is.
func TestWholePartsOfWholeFiles(t *testing.T) {
	for size := range 17 {
		for _, time := range []uint64{1<<61 + 1, 1 << 61, 1<<61 + 1<<8} {
			c := newCatchUpTest(t, NeedleMapInMemory, "")
			c.ours.lastAppendAtNs = time - 1 // that is in 2043, so the next one has this time
			c.write(1, string(make([]byte, size)), c.ours)
			indexFile, err := os.Open(c.ours.FileName(".idx"))
			if err != nil {
				t.Fatal(err)
			}
			defer indexFile.Close()
			datFileSize, _, _ := c.ours.DataBackend.GetStat()
			idxSize, datSize, last, err := c.ours.wholeParts(indexFile)
			if got, want := fmt.Sprint(idxSize, datSize, last, err), fmt.Sprint(types.NeedleMapEntrySize, datFileSize, time, nil); got != want {
				t.Errorf("%d zeros appended at %d: %s, want %s", size, time, got, want)
			}
		}
	}
}

// A delete in a tiered or an EC volume leaves a row, but no record in the .dat.
func TestCutIndexToDatKeepsDeletesWithoutRecord(t *testing.T) {
	c := newCatchUpTest(t, NeedleMapInMemory, "")
	for id := types.NeedleId(1); id <= 3; id++ {
		c.write(id, "some data", c.ours)
	}
	for id := types.NeedleId(1); id <= 2; id++ {
		if err := c.ours.nm.Delete(id, types.Offset{}); err != nil {
			t.Fatal(err)
		}
	}
	c.write(4, "some data", c.ours)
	last := c.ours.lastAppendAtNs
	c.tear(tornRecord)
	if at := c.ours.LastAppendAtNs(); at == 0 || at >= last {
		t.Errorf("the newest record is from %d, want it before %d", at, last)
	}
	c.expectCut(1, false)
	c.tear(otherDamage)
	c.expectCut(0, true)
	for id, want := range []string{"gone", "gone", "some data", "gone"} {
		c.expect(types.NeedleId(id+1), want)
	}
}

// otherDamage is bytes after the last record that are no torn write.
func otherDamage(dat, _ string) {
	f, _ := os.OpenFile(dat, os.O_WRONLY|os.O_APPEND, 0644)
	f.Write(bytes.Repeat([]byte{0xff}, 4096))
	f.Close()
}

func TestCutIndexToDatLeavesAlone(t *testing.T) {
	mark := func(vif string) func(dat, idx string) {
		return func(dat, idx string) {
			tornRecord(dat, idx)
			if err := os.WriteFile(strings.TrimSuffix(dat, ".dat")+".vif", []byte(vif), 0644); err != nil {
				panic(err)
			}
		}
	}
	for name, test := range map[string]struct {
		damage  func(dat, idx string)
		prepare func(c *catchUpTest)
		fails   bool
	}{
		"other damage": {otherDamage, nil, false},
		"last record damaged": {func(dat, _ string) {
			tornRecord(dat, "")
			overwrite(dat, super_block.SuperBlockSize+types.NeedleHeaderSize+types.DataSizeSize, '?')
		}, nil, true},
		"rows for another .dat": {func(dat, idx string) {
			tornRecord(dat, "")
			overwrite(idx, 0, '?') // in the id
		}, nil, true},
		"too many zeros": {func(dat, _ string) {
			stat, _ := os.Stat(dat)
			resize(dat, stat.Size()+maxZeroTail)
		}, nil, true},
		"too long": {func(dat, _ string) {
			overwrite(dat, int64(types.MaxPossibleVolumeSize), '?')
			resize(dat, int64(types.MaxPossibleVolumeSize)+4096)
		}, nil, true},
		"version 2": {func(dat, _ string) {
			tornRecord(dat, "")
			tornRecord(dat, "") // without a time a whole one is 8 bytes shorter
			overwrite(dat, 0, byte(needle.Version2))
		}, nil, false},
		"marked read-only": {tornRecord, func(c *catchUpTest) {
			store := &Store{Locations: []*DiskLocation{{volumes: map[needle.VolumeId]*Volume{1: c.ours}}}}
			if err := store.MarkVolumeReadonly(1, false, false); err != nil {
				c.Fatal(err)
			}
		}, false},
		"marked read-only but for deletes by the master": {tornRecord, func(c *catchUpTest) {
			store := &Store{Locations: []*DiskLocation{{volumes: map[needle.VolumeId]*Volume{1: c.ours}}}}
			if err := store.MarkVolumeReadonly(1, true, false); err != nil {
				c.Fatal(err)
			}
		}, false},
		"marked read-only, then a copy failed": {tornRecord, func(c *catchUpTest) {
			store := &Store{Locations: []*DiskLocation{{volumes: map[needle.VolumeId]*Volume{1: c.ours}}}}
			if err := store.MarkVolumeReadonly(1, false, false); err != nil {
				c.Fatal(err)
			}
			c.failCopy()
		}, false},
		"loaded again when its .idx moved": {tornRecord, func(c *catchUpTest) {
			if err := c.ours.RelocateIndexTo(c.TempDir()); err != nil {
				c.Fatal(err)
			}
		}, false},
		"quarantined after I/O errors, then a copy failed": {tornRecord, func(c *catchUpTest) {
			c.ours.markIoQuarantined()
			c.failCopy()
		}, false},
		"marked read-only but for deletes until a copy failed": {tornRecord, func(c *catchUpTest) { c.ours.RestoreMarks(false, true) }, false},
		"marked writable, then a sync failed": {tornRecord, func(c *catchUpTest) {
			store := &Store{Locations: []*DiskLocation{{volumes: map[needle.VolumeId]*Volume{1: c.ours}}}}
			if err := store.MarkVolumeWritable(1, false); err != nil {
				c.Fatal(err)
			}
			if err := c.ours.syncTakenBack(&countingBackend{syncErr: errFaultyDisk}); err == nil {
				c.Fatal("synced")
			}
		}, false},
		"marked read-only before":                 {mark(`{"version":3,"readOnly":true}`), nil, false},
		"marked read-only but for deletes before": {mark(`{"version":3,"readOnly":true,"readOnlyCanDelete":true}`), nil, false},
		"unavailable":                             {tornRecord, func(c *catchUpTest) { c.ours.ioUnavailable = true }, false},
		"quarantined after I/O errors":            {tornRecord, func(c *catchUpTest) { c.ours.markIoQuarantined() }, false},
		"being replaced by a copy":                {tornRecord, func(c *catchUpTest) { c.ours.StopWrites() }, false},
		"remote":                                  {tornRecord, func(c *catchUpTest) { c.ours.hasRemoteFile.Store(true) }, false},
		"compacted":                               {tornRecord, func(c *catchUpTest) { c.ours.tmpNm = &NeedleMap{} }, false},
		"compacting":                              {tornRecord, func(c *catchUpTest) { c.ours.isCompactionInProgress.Store(true) }, true},
		"closed":                                  {tornRecord, func(c *catchUpTest) { c.ours.Close() }, true},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCatchUpTest(t, NeedleMapInMemory, "")
			c.write(1, "some data", c.ours)
			c.write(2, "some data", c.ours)
			c.tear(test.damage)
			sizes := func() (sizes [2]int64) {
				for i, ext := range []string{".dat", ".idx"} {
					stat, err := os.Stat(c.ours.FileName(ext))
					if err != nil {
						t.Fatal(err)
					}
					sizes[i] = stat.Size()
				}
				return
			}
			before := sizes()
			if test.prepare != nil {
				test.prepare(c)
			}
			if cut, err := c.ours.CutIndexToDat(); cut != 0 || (err != nil) != test.fails || !c.ours.IsReadOnly() {
				t.Errorf("cut %d rows, %v, read-only %v", cut, err, c.ours.IsReadOnly())
			}
			if after := sizes(); after != before {
				t.Errorf("the files had %d bytes, now %d", before, after)
			}
			c.ours.tmpNm = nil
			c.ours.isCompactionInProgress.Store(false) // Close waits for that
		})
	}
}

// More zeros than a power loss leaves are other damage, even with a row past them.
func TestCutIndexToDatLeavesTooManyZeros(t *testing.T) {
	c := newCatchUpTest(t, NeedleMapInMemory, "")
	c.write(1, "some data", c.ours)
	whole, _, _ := c.ours.DataBackend.GetStat()
	c.write(2, strings.Repeat("x", 2*maxZeroTail), c.ours)
	c.tear(func(dat, _ string) {
		resize(dat, whole)
		resize(dat, whole+maxZeroTail+4096)
	})
	idx, _ := os.Stat(c.ours.FileName(".idx"))
	if cut, err := c.ours.CutIndexToDat(); cut != 0 || err == nil || !c.ours.IsReadOnly() {
		t.Errorf("cut %d rows, %v, read-only %v", cut, err, c.ours.IsReadOnly())
	}
	if after, _ := os.Stat(c.ours.FileName(".idx")); after.Size() != idx.Size() {
		t.Errorf("the .idx had %d bytes, now %d", idx.Size(), after.Size())
	}
}

// A copy that failed to replace a torn volume leaves it to be cut.
func TestCutIndexToDatAfterAFailedCopy(t *testing.T) {
	c := newCatchUpTest(t, NeedleMapInMemory, "")
	c.write(1, "some data", c.ours)
	c.write(2, "some data", c.ours)
	c.tear(tornRecord)
	c.failCopy()
	c.expectCut(1, false)
}

// The check at the load can fail for an I/O error in its own repair, too.
func TestTornEndsAfterAFailedRepair(t *testing.T) {
	for rows := range int64(2) {
		c := newCatchUpTest(t, NeedleMapInMemory, "")
		c.write(1, "some data", c.ours)
		c.write(2, "some data", c.ours)
		resize(c.ours.FileName(".idx"), rows*types.NeedleMapEntrySize)
		indexFile, err := os.OpenFile(c.ours.FileName(".idx"), os.O_RDWR, 0644)
		if err != nil {
			t.Fatal(err)
		}
		defer indexFile.Close()
		c.ours.DataBackend = &faultyDatFile{BackendStorageFile: c.ours.DataBackend, failSync: true}
		if _, err = CheckVolumeDataIntegrity(c.ours, indexFile); err == nil || tornEnds(err) {
			t.Errorf("%d rows: %v", rows, err)
		}
	}
}

// unreadableAt is a .dat whose disk fails to read what is at one offset.
type unreadableAt struct {
	backend.BackendStorageFile
	at  int64
	err error
}

func (f unreadableAt) ReadAt(p []byte, off int64) (int, error) {
	if off == f.at {
		return 0, f.err
	}
	return f.BackendStorageFile.ReadAt(p, off)
}

// Nor is an error in reading the last indexed record what a power loss left.
func TestTornEndsAfterAFailedAnchorRead(t *testing.T) {
	for _, readErr := range []error{syscall.EIO, syscall.ETIMEDOUT} {
		t.Run(readErr.Error(), func(t *testing.T) {
			c := newCatchUpTest(t, NeedleMapInMemory, "")
			c.write(1, "some data", c.ours)
			c.write(2, "some data", c.ours)
			resize(c.ours.FileName(".idx"), types.NeedleMapEntrySize)
			indexFile, err := os.OpenFile(c.ours.FileName(".idx"), os.O_RDWR, 0644)
			if err != nil {
				t.Fatal(err)
			}
			defer indexFile.Close()
			c.ours.DataBackend = unreadableAt{c.ours.DataBackend, int64(c.ours.SuperBlock.BlockSize()), readErr}
			if _, err = CheckVolumeDataIntegrity(c.ours, indexFile); err == nil || tornEnds(err) {
				t.Error(err)
			}
		})
	}
}

// After an I/O error the volume is not made writable by another try.
func TestCutIndexToDatTriesOnce(t *testing.T) {
	c := newCatchUpTest(t, NeedleMapInMemory, "")
	c.write(1, "some data", c.ours)
	whole, _, _ := c.ours.DataBackend.GetStat()
	c.write(2, "some data", c.ours)
	c.tear(func(dat, _ string) {
		stat, _ := os.Stat(dat)
		resize(dat, whole)
		resize(dat, stat.Size())
	})
	disk := &countingBackend{BackendStorageFile: c.ours.DataBackend, truncateErr: errFaultyDisk}
	c.ours.DataBackend = disk
	if _, err := c.ours.CutIndexToDat(); !errors.Is(err, errFaultyDisk) {
		t.Errorf("got %v", err)
	}
	disk.truncateErr = nil
	c.expectCut(0, true)
	c.expect(1, "some data")
}

// faultyClose is a .dat whose disk fails during the cut.
type faultyClose struct {
	backend.BackendStorageFile
	fail func() error
}

func (f faultyClose) Close() error {
	return errors.Join(f.fail(), f.BackendStorageFile.Close())
}

func TestCutIndexToDatOnAFaultyDisk(t *testing.T) {
	for name, fail := range map[string]func(v *Volume) error{
		"found by a heartbeat": func(v *Volume) error { v.markIoQuarantined(); return nil },
		"found by the close": func(v *Volume) error {
			tornRecord(v.FileName(".dat"), "") // and more is gone
			return errFaultyDisk
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCatchUpTest(t, NeedleMapInMemory, "")
			c.write(1, "some data", c.ours)
			c.write(2, "some data", c.ours)
			c.write(3, "some data", c.ours)
			c.tear(tornRecord)
			ahead := time.Now().Add(time.Hour) // the clock was wrong at the load
			if err := os.Chtimes(c.ours.IndexFileName()+".sdx", ahead, ahead); err != nil {
				t.Fatal(err)
			}
			c.ours.DataBackend = faultyClose{c.ours.DataBackend, func() error { return fail(c.ours) }}
			c.expectCut(1, true)
			c.expectCut(0, true)
			c.expect(1, "some data")
			if _, found := c.ours.nm.Get(3); found {
				t.Error("the needle map still has a needle that was cut")
			}
		})
	}
}

// Nothing is cut while a database is there that has the rows, too. And a mark
// that could not be saved is none.
func TestCutIndexToDatAfterItsDatabase(t *testing.T) {
	if os.Getuid() == 0 || runtime.GOOS == "windows" {
		t.Skip("root, and anyone on Windows, removes files from any directory")
	}
	c := newCatchUpTest(t, NeedleMapLevelDb, "")
	c.write(1, "some data", c.ours)
	c.write(2, "some data", c.ours)
	c.tear(tornRecord)
	dir, idx := c.ours.dir, c.ours.FileName(".idx")
	os.Chmod(dir, 0555)
	defer os.Chmod(dir, 0755)
	store := &Store{Locations: []*DiskLocation{{volumes: map[needle.VolumeId]*Volume{1: c.ours}}}}
	if err := store.MarkVolumeReadonly(1, false, true); err == nil {
		t.Error("the mark was saved, nothing to test")
	}
	if cut, err := c.ours.CutIndexToDat(); cut != 0 || err == nil || !c.ours.IsReadOnly() {
		t.Errorf("cut %d rows, %v, read-only %v", cut, err, c.ours.IsReadOnly())
	}
	if stat, _ := os.Stat(idx); stat.Size() != 2*types.NeedleMapEntrySize {
		t.Errorf("the .idx has %d bytes", stat.Size())
	}
	os.Chmod(dir, 0755)
	c.expectCut(1, false)
}

// Nor before it is on disk that there is none.
func TestCutIndexToDatSyncsTheRemoval(t *testing.T) {
	if os.Getuid() == 0 || runtime.GOOS == "windows" {
		t.Skip("root, and anyone on Windows, opens any directory")
	}
	c := newCatchUpTest(t, NeedleMapInMemory, "")
	c.write(1, "some data", c.ours)
	c.write(2, "some data", c.ours)
	c.tear(tornRecord)
	os.Chmod(c.ours.dir, 0333) // files can be removed, but it cannot be opened for a sync
	_, err := c.ours.CutIndexToDat()
	os.Chmod(c.ours.dir, 0755)
	if err == nil {
		t.Error("no error")
	}
	c.expectCut(1, false)
}

// A volume that cannot be loaded for writes is loaded for reads again.
func TestCutIndexToDatFallsBack(t *testing.T) {
	if os.Getuid() == 0 || runtime.GOOS == "windows" {
		t.Skip("root, and anyone on Windows, creates files in any directory")
	}
	c := newCatchUpTest(t, NeedleMapLevelDb, "")
	for id := types.NeedleId(1); id <= 5; id++ {
		c.write(id, "some data", c.ours)
	}
	c.tear(tornRecord)
	// The LevelDB a writable volume needs cannot be created here.
	os.RemoveAll(c.ours.FileName(".ldb"))
	os.Chmod(c.ours.dir, 0555)
	defer os.Chmod(c.ours.dir, 0755)
	c.expectCut(1, true)
	for id := types.NeedleId(1); id <= 4; id++ {
		c.expect(id, "some data")
	}
}
