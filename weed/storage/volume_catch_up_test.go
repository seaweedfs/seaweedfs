package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// catchUpTest has a volume and another replica of it.
type catchUpTest struct {
	*testing.T
	kind         NeedleMapKind
	ttl          string
	cookie       types.Cookie
	ours, theirs *Volume
	catchUp      *CatchUp
	asked        func() // called once, after the other replica has answered
}

func newCatchUpTest(t *testing.T, kind NeedleMapKind, ttl string) *catchUpTest {
	c := &catchUpTest{T: t, kind: kind, ttl: ttl, cookie: 7}
	c.ours, c.theirs = c.load(t.TempDir()), c.load(t.TempDir())
	return c
}

func (c *catchUpTest) load(dir string) *Volume {
	c.Helper()
	ttl, _ := needle.ReadTTL(c.ttl)
	placement, _ := super_block.NewReplicaPlacementFromString("001")
	v, err := NewVolume(dir, dir, "", 1, c.kind, placement, ttl, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		c.Fatal(err)
	}
	c.Cleanup(v.Close)
	return v
}

func (c *catchUpTest) write(id types.NeedleId, data string, volumes ...*Volume) {
	c.Helper()
	for _, v := range volumes {
		n := &needle.Needle{Id: id, Cookie: c.cookie, Data: []byte(data), Checksum: needle.NewCRC([]byte(data))}
		if _, _, _, err := v.writeNeedle2(n, true, false, false); err != nil {
			c.Fatal(err)
		}
	}
}

func (c *catchUpTest) delete(id types.NeedleId, volumes ...*Volume) {
	c.Helper()
	for _, v := range volumes {
		if _, err := v.deleteNeedle2(&needle.Needle{Id: id, Cookie: c.cookie}, false); err != nil {
			c.Fatal(err)
		}
	}
}

func (c *catchUpTest) damage(id types.NeedleId, v *Volume) {
	nv, _ := v.nm.Get(id)
	if _, err := v.DataBackend.WriteAt([]byte{'!'}, nv.Offset.ToActualOffset()+types.NeedleHeaderSize+types.DataSizeSize); err != nil {
		c.Fatal(err)
	}
}

func (c *catchUpTest) vacuum(v *Volume) {
	c.Helper()
	if err := errors.Join(v.CompactByIndex(nil), v.CommitCompact()); err != nil {
		c.Fatal(err)
	}
}

// begin returns all the records there. Before the first time it loads our replica
// again, and has a LevelDB map forget that needle 1 was deleted, as older ones do.
func (c *catchUpTest) begin() (dat []byte) {
	c.Helper()
	if c.catchUp == nil {
		dir := c.ours.dir
		c.ours.Close()
		c.ours = c.load(dir)
		if m, ok := c.ours.nm.(*LevelDbNeedleMap); ok {
			if nv, ok := m.Get(1); ok && nv.Size.IsDeleted() {
				levelDbDelete(m.db, 1)
			}
		}
		c.catchUp = &CatchUp{Volume: c.ours}
	}
	dat, err := os.ReadFile(c.theirs.FileName(".dat"))
	if err = errors.Join(err, c.catchUp.Begin()); err != nil {
		c.Fatal(err)
	}
	return dat[super_block.SuperBlockSize:]
}

func (c *catchUpTest) apply(dat []byte) (failed error) {
	c.Helper()
	if _, err := ForEachRecord(1, dat, 1<<20, func(n *needle.Needle) {
		failed = errors.Join(failed, c.catchUp.Apply(n, c.has))
	}); err != nil {
		c.Fatal(err)
	}
	return failed
}

func (c *catchUpTest) has(n *needle.Needle) (bool, error) {
	there := &needle.Needle{Id: n.Id}
	_, err := c.theirs.readNeedle(there, nil, nil)
	if asked := c.asked; asked != nil {
		c.asked = nil
		asked()
	}
	return err == nil && (n.Size == 0 || there.Cookie == n.Cookie && bytes.Equal(there.Data, n.Data)), nil
}

func (c *catchUpTest) expect(id types.NeedleId, want string) {
	c.Helper()
	n, got := &needle.Needle{Id: id}, "gone"
	if _, err := c.ours.readNeedle(n, nil, nil); err == nil {
		got = string(n.Data)
	}
	if got != want {
		c.Errorf("needle %d: %q, want %q", id, got, want)
	}
}

func (c *catchUpTest) expectDone(written, deleted, left int) {
	c.Helper()
	if u := c.catchUp; u.Written != written || u.Deleted != deleted || len(u.Left) != left {
		c.Errorf("wrote %d, deleted %d, left %v alone; want %d, %d, %d", u.Written, u.Deleted, u.Left, written, deleted, left)
	}
}

func TestReplicasToCatchUp(t *testing.T) {
	c, store := &catchUpTest{T: t}, &Store{}
	for range 2 {
		store.Locations = append(store.Locations, &DiskLocation{Directory: t.TempDir(), volumes: make(map[needle.VolumeId]*Volume)})
	}
	add := func(disk int, vid needle.VolumeId, lastAppend uint64) *Volume {
		v := c.load(t.TempDir())
		v.lastAppendAtNs = lastAppend
		store.Locations[disk].volumes[vid] = v
		return v
	}
	expect := func(want ...string) (disks []*DiskToCatchUp) {
		t.Helper()
		disks = store.ReplicasToCatchUp(100)
		for i, disk := range disks {
			if got := fmt.Sprint(disk.Newest, disk.LastAppends, disk.Torn); got != want[i] {
				t.Errorf("disk %d: %s, want %s", i, got, want[i])
			}
		}
		return disks
	}
	save := func(disks []*DiskToCatchUp) {
		t.Helper()
		for _, disk := range disks {
			if err := disk.Save(); err != nil {
				t.Fatal(err)
			}
		}
	}
	first := add(0, 1, 50)
	add(0, 2, 70).ReplicaPlacement = &super_block.ReplicaPlacement{}
	add(0, 3, 90).volumeInfo.Version = uint32(needle.Version2)
	add(0, 4, 90).hasRemoteFile.Store(true)
	add(0, 5, 1000)
	last := add(1, 6, 10)
	disks := expect("70 map[1:50 5:1000] map[]", "10 map[6:10] map[]")

	// The server stops before volumes 1 and 6 are done, but after they were written to.
	delete(disks[0].LastAppends, 5)
	disks[0].Torn[1], disks[1].Torn[6] = true, true
	save(disks)
	first.lastAppendAtNs, last.lastAppendAtNs = 80, 90
	disks = expect("70 map[1:50 5:1000] map[1:true]", "10 map[6:10] map[6:true]")
	delete(store.Locations[1].volumes, 6)
	expect("70 map[1:50 5:1000] map[1:true]", "0 map[] map[]")
	clear(disks[0].LastAppends)
	save(disks[:1])
	expect("80 map[1:80 5:1000] map[]", "0 map[] map[]")
	if err := os.WriteFile(disks[0].fileName, []byte("{"), 0644); err != nil {
		t.Fatal(err)
	}
	expect("80 map[1:80 5:1000] map[]", "0 map[] map[]")
}

func TestCatchUp(t *testing.T) {
	tests := map[string]struct {
		prepare                func(c *catchUpTest)
		want                   string
		written, deleted, left int
	}{
		"missing":        {func(c *catchUpTest) { c.write(1, "a", c.theirs) }, "a", 1, 0, 0},
		"same":           {func(c *catchUpTest) { c.write(1, "a", c.ours, c.theirs) }, "a", 0, 0, 0},
		"differs":        {func(c *catchUpTest) { c.write(1, "a", c.ours); c.write(1, "b", c.theirs) }, "a", 0, 0, 1},
		"another cookie": {func(c *catchUpTest) { c.write(1, "a", c.ours); c.cookie++; c.write(1, "a", c.theirs) }, "a", 0, 0, 1},
		"damaged":        {func(c *catchUpTest) { c.write(1, "a", c.ours, c.theirs); c.damage(1, c.ours) }, "a", 1, 0, 0},
		"points at another needle": {func(c *catchUpTest) {
			c.write(2, "b", c.ours)
			c.write(1, "a", c.ours, c.theirs)
			nv, _ := c.ours.nm.Get(2)
			if err := c.ours.nm.Put(1, nv.Offset, nv.Size); err != nil {
				c.Fatal(err)
			}
		}, "a", 1, 0, 0},
		"points at another needle with another cookie": {func(c *catchUpTest) {
			c.cookie++
			c.write(2, "b", c.ours)
			c.cookie--
			c.write(1, "a", c.ours, c.theirs)
			nv, _ := c.ours.nm.Get(2)
			if err := c.ours.nm.Put(1, nv.Offset, nv.Size); err != nil {
				c.Fatal(err)
			}
		}, "b", 0, 0, 1},
		"deleted here":  {func(c *catchUpTest) { c.write(1, "a", c.ours, c.theirs); c.delete(1, c.ours) }, "gone", 0, 0, 0},
		"deleted there": {func(c *catchUpTest) { c.write(1, "a", c.ours, c.theirs); c.delete(1, c.theirs) }, "gone", 0, 1, 0},
		"differs, deleted there": {func(c *catchUpTest) {
			c.write(1, "a", c.ours)
			c.write(1, "b", c.theirs)
			c.delete(1, c.theirs)
		}, "gone", 0, 1, 0},
		"deleted there, clock ahead here": {func(c *catchUpTest) {
			c.ours.lastAppendAtNs += uint64(CatchUpOverlap) - uint64(time.Second)
			c.write(1, "a", c.ours, c.theirs)
			c.delete(1, c.theirs)
		}, "gone", 0, 1, 0},
		"another cookie, deleted there, clock ahead here": {func(c *catchUpTest) {
			c.ours.lastAppendAtNs += uint64(CatchUpOverlap) - uint64(time.Second)
			c.write(1, "a", c.ours)
			c.cookie++
			c.write(1, "a", c.theirs)
			c.delete(1, c.theirs)
		}, "a", 0, 0, 1},
		"deleted there long before": {func(c *catchUpTest) {
			c.ours.lastAppendAtNs += 2 * uint64(CatchUpOverlap)
			c.write(1, "a", c.ours, c.theirs)
			c.delete(1, c.theirs)
		}, "a", 0, 0, 1},
		"deleted there twice, here once": {func(c *catchUpTest) {
			c.write(1, "a", c.ours, c.theirs)
			c.delete(1, c.ours, c.theirs)
			c.write(1, "a", c.ours, c.theirs)
			c.delete(1, c.theirs)
		}, "gone", 0, 1, 0},
		"deleted, written again here": {func(c *catchUpTest) {
			c.write(1, "a", c.ours, c.theirs)
			c.delete(1, c.ours, c.theirs)
			c.write(1, "a", c.ours)
		}, "a", 0, 0, 1},
		"deleted, written again there": {func(c *catchUpTest) {
			c.write(1, "a", c.ours, c.theirs)
			c.delete(1, c.theirs)
			c.write(1, "b", c.theirs)
		}, "a", 0, 0, 1},
		"deleted, written again, clock behind here": {func(c *catchUpTest) {
			c.theirs.lastAppendAtNs += uint64(time.Hour)
			c.write(1, "a", c.ours, c.theirs)
			c.delete(1, c.ours, c.theirs)
			c.write(1, "a", c.ours, c.theirs)
		}, "a", 0, 0, 0},
		"emptied there":          {func(c *catchUpTest) { c.write(1, "a", c.ours, c.theirs); c.write(1, "", c.theirs) }, "a", 0, 0, 0},
		"missing, deleted there": {func(c *catchUpTest) { c.write(1, "a", c.theirs); c.delete(1, c.theirs) }, "gone", 0, 0, 0},
		"missing, written again there": {func(c *catchUpTest) {
			c.write(1, "a", c.theirs)
			c.write(1, "b", c.theirs)
			c.delete(1, c.theirs)
			c.write(1, "c", c.theirs)
		}, "c", 1, 0, 0},
		"missing, empty":            {func(c *catchUpTest) { c.write(1, "", c.theirs) }, "gone", 0, 0, 0},
		"empty":                     {func(c *catchUpTest) { c.write(1, "", c.ours, c.theirs) }, "", 0, 0, 0},
		"empty here":                {func(c *catchUpTest) { c.write(1, "", c.ours); c.write(1, "a", c.theirs) }, "", 0, 0, 0},
		"empty here, deleted there": {func(c *catchUpTest) { c.write(1, "", c.ours, c.theirs); c.delete(1, c.theirs) }, "gone", 0, 1, 0},
		"deleted, but not in the .idx": {func(c *catchUpTest) {
			c.write(1, "a", c.ours, c.theirs)
			c.delete(1, c.theirs, c.ours)
			if err := os.Truncate(c.ours.FileName(".idx"), 2*types.NeedleMapEntrySize); err != nil {
				c.Fatal(err)
			}
		}, "gone", 0, 0, 0},
		"deleted by an older version, but not in the .idx": {func(c *catchUpTest) {
			c.write(1, "a", c.ours, c.theirs)
			c.vacuum(c.ours)
			c.ours.volumeInfo.VacuumedCompactionRevision = 0 // as an older version leaves it
			c.delete(1, c.theirs, c.ours)
			end, _, _ := c.ours.DataBackend.GetStat()
			noChecksum := make([]byte, needle.NeedleChecksumSize) // as in the record of a delete by an older version
			_, err := c.ours.DataBackend.WriteAt(noChecksum, end-needle.NeedleBodyLength(0, c.ours.Version()))
			if err = errors.Join(err, c.ours.SaveVolumeInfo(), os.Truncate(c.ours.FileName(".idx"), 2*types.NeedleMapEntrySize)); err != nil {
				c.Fatal(err)
			}
		}, "gone", 0, 1, 0},
	}
	for name, test := range tests {
		for _, kind := range []NeedleMapKind{NeedleMapInMemory, NeedleMapLevelDb} {
			for _, ttl := range []string{"", "3d"} {
				t.Run(name+" "+[]string{"memory", "leveldb"}[kind]+" "+ttl, func(t *testing.T) {
					c, test := newCatchUpTest(t, kind, ttl), test
					c.write(9, "x", c.ours, c.theirs)
					test.prepare(c)
					for range 2 { // the second time there is nothing left to do
						if err := c.apply(c.begin()); err != nil {
							t.Fatal(err)
						}
						c.expect(1, test.want)
						c.expect(9, "x")
						c.expectDone(test.written, test.deleted, test.left)
						test.written, test.deleted = 0, 0
						c.catchUp = &CatchUp{Volume: c.ours}
					}
				})
			}
		}
	}
}

// Clients go on while the records of the other replica are applied.
func TestCatchUpWithClients(t *testing.T) {
	tests := map[string]struct {
		prepare, during        func(c *catchUpTest) // during: after the records were read there, or once it asks
		want                   string
		written, deleted, left int
	}{
		"written": {func(c *catchUpTest) { c.write(1, "a", c.theirs) },
			func(c *catchUpTest) { c.write(1, "a", c.ours) }, "a", 0, 0, 0},
		"written, then deleted": {func(c *catchUpTest) { c.write(1, "a", c.theirs) },
			func(c *catchUpTest) { c.write(1, "a", c.ours); c.delete(1, c.ours, c.theirs) }, "gone", 0, 0, 0},
		"deleted": {func(c *catchUpTest) { c.write(1, "a", c.ours, c.theirs); c.delete(1, c.theirs) },
			func(c *catchUpTest) { c.delete(1, c.ours) }, "gone", 0, 0, 0},
		"damaged, then deleted": {func(c *catchUpTest) { c.write(1, "a", c.ours, c.theirs); c.damage(1, c.ours); c.write(2, "b", c.ours) },
			func(c *catchUpTest) { c.delete(1, c.ours) }, "gone", 0, 0, 0},
		// The other replica gets the last write only after this one.
		"written again": {func(c *catchUpTest) { c.write(1, "a", c.ours, c.theirs); c.delete(1, c.theirs) },
			func(c *catchUpTest) { c.write(1, "b", c.ours) }, "b", 0, 0, 0},
		"deleted, then written again": {func(c *catchUpTest) { c.write(1, "a", c.ours, c.theirs); c.delete(1, c.theirs) },
			func(c *catchUpTest) { c.delete(1, c.ours); c.write(1, "a", c.ours) }, "a", 0, 0, 0},
	}
	for name, test := range tests {
		for _, asked := range []bool{false, true} {
			t.Run(fmt.Sprint(name, asked), func(t *testing.T) {
				c := newCatchUpTest(t, NeedleMapInMemory, "")
				test.prepare(c)
				dat := c.begin()
				if asked {
					c.asked = func() { test.during(c) }
				} else {
					test.during(c)
				}
				if err := c.apply(dat); err != nil || c.asked != nil {
					t.Fatal("did not ask", err)
				}
				c.expect(1, test.want)
				c.expectDone(test.written, test.deleted, test.left)
			})
		}
	}
}

// A client may delete a needle right before it is written back here. The next
// pass or try has that delete, which is older than the needle here.
func TestCatchUpFollowsWhatItWrote(t *testing.T) {
	for _, stopped := range []bool{false, true} { // before the next pass
		c := newCatchUpTest(t, NeedleMapInMemory, "")
		c.write(1, "a", c.theirs)
		c.write(2, "b", c.theirs)
		c.asked = func() { c.delete(1, c.theirs) }
		c.apply(c.begin())
		c.expect(1, "a")
		c.expectDone(2, 0, 0)
		c.delete(2, c.ours)
		written := 2
		if stopped {
			c.catchUp, written = nil, 0
		}
		c.apply(c.begin())
		c.expect(1, "gone")
		c.expect(2, "gone")
		c.expectDone(written, 1, 0)
	}
}

func TestCatchUpKeepsTheRecord(t *testing.T) {
	c := newCatchUpTest(t, NeedleMapInMemory, "")
	n := &needle.Needle{Id: 1, Cookie: 7, Data: []byte("data"), Checksum: needle.NewCRC([]byte("data")),
		Name: []byte("name"), Mime: []byte("text/x"), Pairs: []byte(`{"a":"b"}`), PairsSize: 9, LastModified: 12345}
	n.Ttl, _ = needle.ReadTTL("5d")
	n.Flags = needle.FlagHasName | needle.FlagHasMime | needle.FlagHasPairs | needle.FlagHasLastModifiedDate | needle.FlagHasTtl |
		needle.FlagIsCompressed | needle.FlagIsChunkManifest
	if _, _, _, err := c.theirs.writeNeedle2(n, true, false, false); err != nil {
		t.Fatal(err)
	}
	c.apply(c.begin())
	var records [2][]byte // without the append time
	for i, v := range []*Volume{c.ours, c.theirs} {
		if nv, ok := v.nm.Get(1); ok {
			records[i], _ = needle.ReadNeedleBlob(v.DataBackend, nv.Offset.ToActualOffset(), nv.Size, v.Version())
			records[i] = records[i][:types.NeedleHeaderSize+int(nv.Size)+needle.NeedleChecksumSize]
		}
	}
	if len(records[0]) == 0 || !bytes.Equal(records[0], records[1]) {
		t.Errorf("here  %x\nthere %x", records[0], records[1])
	}
}

// A vacuum erases the trace of a needle that was deleted here, but not there.
func TestCatchUpAfterVacuum(t *testing.T) {
	c := newCatchUpTest(t, NeedleMapInMemory, "")
	for id := types.NeedleId(1); id <= 5; id++ {
		c.write(id, "x", c.ours, c.theirs)
	}
	c.delete(1, c.ours)
	c.delete(2, c.ours, c.theirs)
	c.vacuum(c.ours)
	c.write(2, "x", c.ours)
	c.write(6, "x", c.theirs)
	c.delete(3, c.theirs)
	again := func(written, deleted, left int) {
		t.Helper()
		c.catchUp = nil
		if err := c.apply(c.begin()); err != nil {
			t.Fatal(err)
		}
		c.expectDone(written, deleted, left)
	}
	again(1, 1, 2)
	c.expect(1, "gone")
	c.expect(2, "x") // written again after the delete
	c.expect(3, "gone")
	c.expect(6, "x") // a key no vacuum has seen

	c.ours.volumeInfo.VacuumedCompactionRevision = 0 // as an older version leaves it
	if err := c.ours.SaveVolumeInfo(); err != nil {
		t.Fatal(err)
	}
	c.write(7, "x", c.theirs)
	again(0, 0, 3)
	c.expect(7, "gone")

	c.delete(5, c.ours, c.theirs)
	c.write(8, "x", c.theirs)
	c.theirs.lastAppendAtNs += 2 * uint64(CatchUpOverlap)
	c.write(9, "x", c.theirs)
	again(1, 0, 4)
	c.expect(1, "gone")
	c.expect(7, "gone")
	c.expect(8, "gone") // the clocks may differ by more than that
	c.expect(9, "x")    // written after a delete that no vacuum has erased
}

type noStat struct{ backend.BackendStorageFile }

func (noStat) GetStat() (int64, time.Time, error) { return 0, time.Time{}, errors.New("no stat") }

func TestCatchUpRefused(t *testing.T) {
	c := newCatchUpTest(t, NeedleMapInMemory, "")
	c.write(1, "a", c.ours, c.theirs)
	c.write(2, "b", c.theirs)
	c.delete(1, c.theirs)
	expectError := func(why string, has func(*needle.Needle) (bool, error)) {
		t.Helper()
		size, _, _ := c.ours.FileStat()
		for _, n := range []*needle.Needle{{Id: 1, AppendAtNs: c.theirs.lastAppendAtNs}, {Id: 2, Size: 6, Data: []byte("b"), AppendAtNs: c.theirs.lastAppendAtNs}} {
			if err := c.catchUp.Apply(n, has); err == nil {
				t.Errorf("%s: needle %d was applied", why, n.Id)
			}
		}
		if after, _, _ := c.ours.FileStat(); after != size {
			t.Errorf("%s: the .dat went from %d to %d bytes", why, size, after)
		}
	}
	c.begin()
	dat := c.ours.DataBackend
	c.ours.DataBackend = noStat{dat}
	if err := c.catchUp.Begin(); err == nil {
		t.Error("began without the size of the .dat")
	}
	c.ours.DataBackend = dat
	c.begin()
	expectError("no answer", func(*needle.Needle) (bool, error) { return true, errors.New("no answer") })
	c.ours.noWriteOrDelete = true
	expectError("read only", c.has)
	c.ours.noWriteOrDelete = false
	c.ours.CompactionRevision++
	expectError("vacuumed", c.has)
	c.ours.CompactionRevision--
	c.ours.Close()
	expectError("closed", c.has)
}

// A delete that the other replica took before our write does not undo it when our
// record cannot be read just now.
func TestCatchUpWhileTheDiskHangs(t *testing.T) {
	c := newCatchUpTest(t, NeedleMapInMemory, "")
	c.write(1, "old", c.ours, c.theirs)
	c.write(2, "old", c.ours, c.theirs)
	c.delete(1, c.theirs)
	c.ours.lastAppendAtNs = uint64(time.Now().Add(time.Hour).UnixNano())
	c.write(1, "new", c.ours)
	c.write(2, "new", c.ours)
	dat := c.begin()
	t.Run("hangs", func(t *testing.T) {
		hangDisk(t, c.ours.dir)
		if err := c.apply(dat); !errors.Is(err, backend.ErrDiskHangs) {
			t.Error(err)
		}
	})
	c.expect(1, "new")
	c.expect(2, "new")
	c.expectDone(0, 0, 0)
}

func TestForEachRecord(t *testing.T) {
	c := newCatchUpTest(t, NeedleMapInMemory, "")
	c.write(1, "a", c.theirs)
	c.write(2, "b", c.theirs)
	c.write(3, "c", c.theirs)
	c.damage(2, c.theirs)
	dat, _ := os.ReadFile(c.theirs.FileName(".dat"))
	dat = dat[super_block.SuperBlockSize:]
	size := len(dat) / 3
	for end := range dat {
		var ids []types.NeedleId
		rest, err := ForEachRecord(1, dat[:end], 1<<20, func(n *needle.Needle) { ids = append(ids, n.Id) })
		if err != nil || len(rest) != end%size || len(ids) != min(end/size, 1) {
			t.Fatalf("%d of %d bytes: needles %v, %d bytes left, %v", end, len(dat), ids, len(rest), err)
		}
	}
	for _, damaged := range []types.Size{-1, 1<<20 + 1} {
		types.SizeToBytes(dat[size+types.CookieSize+types.NeedleIdSize:], damaged)
		var ids []types.NeedleId
		if _, err := ForEachRecord(1, dat, 1<<20, func(n *needle.Needle) { ids = append(ids, n.Id) }); err == nil || len(ids) != 1 {
			t.Errorf("size %d: needles %v, %v", damaged, ids, err)
		}
	}
}
