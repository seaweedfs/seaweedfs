package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// catchUpTest has a volume and another replica of it.
type catchUpTest struct {
	*testing.T
	kind         NeedleMapKind
	ttl          string
	ours, theirs *Volume
	catchUp      *CatchUp
}

func newCatchUpTest(t *testing.T, kind NeedleMapKind, ttl string) *catchUpTest {
	c := &catchUpTest{T: t, kind: kind, ttl: ttl}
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
		n := &needle.Needle{Id: id, Cookie: 7, Data: []byte(data), Checksum: needle.NewCRC([]byte(data))}
		if _, _, _, err := v.writeNeedle2(n, true, false, false); err != nil {
			c.Fatal(err)
		}
	}
}

func (c *catchUpTest) delete(id types.NeedleId, volumes ...*Volume) {
	c.Helper()
	for _, v := range volumes {
		if _, err := v.deleteNeedle2(&needle.Needle{Id: id, Cookie: 7}, false); err != nil {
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

// apply applies all the records there. Before the first time it loads our replica
// again, and has a LevelDB map forget that needle 1 was deleted, as older ones do.
func (c *catchUpTest) apply() (failed error) {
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
	if err == nil {
		err = c.catchUp.Begin()
	}
	if err != nil {
		c.Fatal(err)
	}
	if _, err = ForEachRecord(1, dat[super_block.SuperBlockSize:], 1<<20, func(n *needle.Needle) {
		failed = errors.Join(failed, c.catchUp.Apply(n))
	}); err != nil {
		c.Fatal(err)
	}
	return failed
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
			if got := fmt.Sprint(disk.Newest, disk.LastAppends); got != want[i] {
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
	disks := expect("70 map[1:50 5:70]", "10 map[6:10]")

	// The server stops before volumes 1 and 6 are done, but after they were written to.
	delete(disks[0].LastAppends, 5)
	save(disks)
	first.lastAppendAtNs, last.lastAppendAtNs = 80, 90
	disks = expect("70 map[1:50 5:80]", "10 map[6:10]")
	delete(store.Locations[1].volumes, 6)
	expect("70 map[1:50 5:80]", "0 map[]")
	clear(disks[0].LastAppends)
	save(disks[:1])
	expect("80 map[1:80 5:80]", "0 map[]")
	if err := os.WriteFile(disks[0].fileName, []byte("{"), 0644); err != nil {
		t.Fatal(err)
	}
	expect("80 map[1:80 5:80]", "0 map[]")
}

func TestCatchUp(t *testing.T) {
	tests := map[string]struct {
		prepare                func(c *catchUpTest)
		want                   string
		written, deleted, left int
	}{
		"missing": {func(c *catchUpTest) { c.write(1, "a", c.theirs) }, "a", 1, 0, 0},
		"same":    {func(c *catchUpTest) { c.write(1, "a", c.ours, c.theirs) }, "a", 0, 0, 0},
		"differs": {func(c *catchUpTest) { c.write(1, "a", c.ours); c.write(1, "b", c.theirs) }, "a", 0, 0, 1},
		"another cookie": {func(c *catchUpTest) {
			c.write(1, "a", c.ours)
			c.theirs.writeNeedle2(&needle.Needle{Id: 1, Cookie: 8, Data: []byte("a"), Checksum: needle.NewCRC([]byte("a"))}, true, false, false)
		}, "a", 0, 0, 1},
		"damaged":       {func(c *catchUpTest) { c.write(1, "a", c.ours, c.theirs); c.damage(1, c.ours) }, "a", 1, 0, 0},
		"deleted here":  {func(c *catchUpTest) { c.write(1, "a", c.ours, c.theirs); c.delete(1, c.ours) }, "gone", 0, 0, 0},
		"deleted there": {func(c *catchUpTest) { c.write(1, "a", c.ours, c.theirs); c.delete(1, c.theirs) }, "gone", 0, 1, 0},
		"differs, deleted there": {func(c *catchUpTest) {
			c.write(1, "a", c.ours)
			c.write(1, "b", c.theirs)
			c.delete(1, c.theirs)
		}, "gone", 0, 1, 0},
		"deleted there, clock ahead here": {func(c *catchUpTest) {
			c.ours.lastAppendAtNs += uint64(time.Hour)
			c.write(1, "a", c.ours, c.theirs)
			c.delete(1, c.theirs)
		}, "gone", 0, 1, 0},
		"deleted, written again here": {func(c *catchUpTest) {
			c.write(1, "a", c.ours, c.theirs)
			c.delete(1, c.ours, c.theirs)
			c.write(1, "a", c.ours)
		}, "a", 0, 0, 0},
		"missing, deleted there": {func(c *catchUpTest) { c.write(1, "a", c.theirs); c.delete(1, c.theirs) }, "gone", 1, 1, 0},
		"missing, written again there": {func(c *catchUpTest) {
			c.write(1, "a", c.theirs)
			c.write(1, "b", c.theirs)
			c.delete(1, c.theirs)
			c.write(1, "c", c.theirs)
		}, "c", 3, 1, 0},
		"missing, empty": {func(c *catchUpTest) { c.write(1, "", c.theirs) }, "gone", 0, 0, 0},
	}
	for name, test := range tests {
		for _, kind := range []NeedleMapKind{NeedleMapInMemory, NeedleMapLevelDb} {
			for _, ttl := range []string{"", "3d"} {
				t.Run(name+" "+[]string{"memory", "leveldb"}[kind]+" "+ttl, func(t *testing.T) {
					c, test := newCatchUpTest(t, kind, ttl), test
					c.write(9, "x", c.ours, c.theirs)
					test.prepare(c)
					for range 2 { // the second pass has nothing left to do
						if err := c.apply(); err != nil {
							t.Fatal(err)
						}
						c.expect(1, test.want)
						c.expect(9, "x")
						c.expectDone(test.written, test.deleted, test.left)
						test.written, test.deleted = 0, 0
					}
				})
			}
		}
	}
}

func TestCatchUpFollowsWhatItWrote(t *testing.T) {
	for _, stopped := range []bool{false, true} { // before it is done
		c := newCatchUpTest(t, NeedleMapInMemory, "")
		c.apply()
		c.ours.lastAppendAtNs = uint64(time.Now().Add(time.Hour).UnixNano()) // our copies are newer than the deletes there
		c.write(1, "a", c.theirs)
		c.write(2, "b", c.theirs)
		c.apply()
		c.expectDone(2, 0, 0)
		c.delete(1, c.theirs)
		c.delete(2, c.ours)
		if stopped {
			c.catchUp = nil
		}
		c.apply()
		c.expect(1, "gone")
		c.expect(2, "gone")
		c.expectDone(0, 1, 0)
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
	c.apply()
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
	c.apply()
	c.expect(1, "gone")
	c.expect(2, "x") // written again after the delete
	c.expect(6, "x") // a key no vacuum has seen
	c.expectDone(1, 0, 1)

	c.ours.volumeInfo.VacuumedCompactionRevision = 0 // as an older version leaves it
	c.write(7, "x", c.theirs)
	c.apply()
	c.expect(7, "gone")
	c.expectDone(0, 0, 2)

	c.delete(5, c.ours, c.theirs)
	c.write(8, "x", c.theirs)
	c.theirs.lastAppendAtNs += 2 * uint64(CatchUpOverlap)
	c.write(9, "x", c.theirs)
	c.apply()
	c.expect(1, "gone")
	c.expect(7, "gone")
	c.expect(8, "gone") // the clocks may differ by more than that
	c.expect(9, "x")    // written after a delete that no vacuum has erased
	c.expectDone(1, 0, 3)
}

func TestCatchUpRefused(t *testing.T) {
	c := newCatchUpTest(t, NeedleMapInMemory, "")
	c.write(1, "a", c.theirs)
	c.write(2, "b", c.ours, c.theirs)
	c.delete(2, c.theirs)
	c.apply()
	c.write(3, "c", c.theirs)
	c.delete(1, c.theirs)
	size, _, _ := c.ours.FileStat()
	c.ours.noWriteOrDelete = true
	if err := c.apply(); err == nil {
		t.Error("applied to a read-only volume")
	}
	c.ours.noWriteOrDelete = false
	c.ours.CompactionRevision++
	n := &needle.Needle{Id: 3, Size: 1, AppendAtNs: c.theirs.lastAppendAtNs}
	if err := c.catchUp.Apply(n); err == nil {
		t.Error("applied after a vacuum")
	}
	c.ours.CompactionRevision--
	if after, _, _ := c.ours.FileStat(); after != size {
		t.Errorf("the .dat went from %d to %d bytes", size, after)
	}
	c.ours.Close()
	if err := c.catchUp.Apply(n); err == nil {
		t.Error("applied to a closed volume")
	}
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
