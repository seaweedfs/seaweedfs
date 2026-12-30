package filer_sync

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/spf13/viper"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	leveldb "github.com/seaweedfs/seaweedfs/weed/filer/leveldb2"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const leveldb3Toml = "[leveldb3]\nenabled = true\ndir = \"%s/filerldb3\"\n"

// seedOldFile stores a file as filers did before entries had an inode number.
func seedOldFile(t *testing.T, clusterDir, path string, created time.Time) {
	store := &leveldb.LevelDB2Store{}
	config := util.NewViperProxy(viper.New())
	config.Set("dir", clusterDir+"/filerldb2")
	if err := store.Initialize(config, ""); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	entry := &filer.Entry{FullPath: util.FullPath(path), Attr: filer.Attr{Mtime: created, Crtime: created, Mode: 0644, FileSize: 3}, Content: []byte("old")}
	if err := store.InsertEntry(context.Background(), entry); err != nil {
		t.Fatal(err)
	}
}

func shownInode(entry *filer_pb.Entry, path string) uint64 {
	dir, _ := util.FullPath(path).DirAndName()
	return filer.FromPbEntry(dir, entry).ShownInode()
}

func startSync(t *testing.T, a, b *cluster, aPath, bPath string, oneWay bool, more ...string) *process {
	return startWeed(t, "sync", append([]string{"filer.sync", "-a=" + a.filer, "-b=" + b.filer, "-a.path=" + aPath, "-b.path=" + bPath, fmt.Sprintf("-isActivePassive=%v", oneWay)}, more...)...)
}

func TestHardLinksAndInodes(t *testing.T) {
	for _, store := range []string{"leveldb2", "leveldb3"} {
		for _, oneWay := range []bool{true, false} {
			for _, dirs := range [][2]string{{"/buckets/data", "/buckets/data"}, {"/buckets/data", "/buckets/copy"}, {"/data", "/copy"}} {
				t.Run(fmt.Sprintf("%s/oneWay=%v/%s to %s", store, oneWay, dirs[0], dirs[1]), func(t *testing.T) {
					t.Parallel()
					testHardLinksAndInodes(t, store, oneWay, dirs[0], dirs[1])
				})
			}
		}
	}
}

func testHardLinksAndInodes(t *testing.T, store string, oneWay bool, aPath, bPath string) {
	aDir, bDir := t.TempDir(), t.TempDir()
	created := time.Unix(1600000000, 0)
	aStore, bStore := "", ""
	if store == "leveldb3" {
		aStore, bStore = fmt.Sprintf(leveldb3Toml, aDir), fmt.Sprintf(leveldb3Toml, bDir)
	} else {
		seedOldFile(t, aDir, aPath+"/old", created)
		seedOldFile(t, bDir, bPath+"/old", created)
	}
	a, b := startCluster(t, "a", aDir, aStore), startCluster(t, "b", bDir, bStore)
	startSync(t, a, b, aPath, bPath, oneWay)

	t.Run("numbers", func(t *testing.T) {
		a, b := a.in(t), b.in(t)
		a.must(a.put(aPath+"/plain", "one"))
		b.waitContent("one", bPath+"/plain")
		from, err := a.entry(aPath + "/plain")
		a.must(err)
		to, err := b.entry(bPath + "/plain")
		b.must(err)
		if same := from.Attributes.Inode == to.Attributes.Inode; to.Attributes.Inode == 0 || same != (aPath == bPath) {
			t.Errorf("inode %d arrived as %d", from.Attributes.Inode, to.Attributes.Inode)
		}
		a.write(aPath+"/plain", "two")
		b.waitContent("two", bPath+"/plain")
		if again, err := b.entry(bPath + "/plain"); err != nil || again.Attributes.Inode != to.Attributes.Inode {
			t.Errorf("a write changed inode %d to %d, %v", to.Attributes.Inode, again.GetAttributes().GetInode(), err)
		}
	})

	if store == "leveldb2" {
		t.Run("old file", func(t *testing.T) {
			a, b := a.in(t), b.in(t)
			before, err := b.entry(bPath + "/old")
			b.must(err)
			shown := shownInode(before, bPath+"/old")
			if before.Attributes.Inode != 0 || shown == 0 {
				t.Fatalf("seeded with inode %d, shown as %d", before.Attributes.Inode, shown)
			}
			a.write(aPath+"/old", "new")
			b.waitContent("new", bPath+"/old")
			after, err := b.entry(bPath + "/old")
			b.must(err)
			if got := shownInode(after, bPath+"/old"); got != shown {
				t.Errorf("a write on the other side changed the inode from %d to %d", shown, got)
			}
		})
	}

	t.Run("links", func(t *testing.T) {
		a, b := a.in(t), b.in(t)
		a.must(a.put(aPath+"/f1", "one"))
		b.waitContent("one", bPath+"/f1")
		a.link(aPath+"/f1", aPath+"/f2", filer.NewHardLinkId())
		a.link(aPath+"/f2", aPath+"/sub/f3", nil)
		id := b.waitLinked("one", bPath+"/f1", bPath+"/f2", bPath+"/sub/f3")

		a.write(aPath+"/f1", "two") // sends an event for this name only
		b.waitLinked("two", bPath+"/f1", bPath+"/f2", bPath+"/sub/f3")
		a.remove(aPath + "/f1")
		b.waitGone(bPath + "/f1")
		b.waitLinked("two", bPath+"/f2", bPath+"/sub/f3")

		a.must(a.put(aPath+"/other", "other"))
		b.waitContent("other", bPath+"/other")
		a.rename(aPath+"/other", aPath+"/f2") // ln -f, or a save that replaces the file
		b.waitGone(bPath + "/other")
		b.waitContent("other", bPath+"/f2")
		b.waitLinked("two", bPath+"/sub/f3")

		a.write(aPath+"/sub/f3", "newer")
		b.waitContent("newer", bPath+"/sub/f3")
		a.link(aPath+"/sub/f3", aPath+"/f4", nil)
		b.waitLinked("newer", bPath+"/sub/f3", bPath+"/f4")
		a.must(a.put("/unsynced/old", "old"))
		old, err := a.entry("/unsynced/old")
		a.must(err)
		a.update(aPath+"/f4", func(entry *filer_pb.Entry) { // replaced by a file with an older time
			entry.HardLinkId, entry.HardLinkCounter, entry.Chunks, entry.Content = nil, 0, old.Chunks, old.Content
			entry.Attributes = old.Attributes
			entry.Attributes.Mtime -= 1000
		})
		b.waitContent("old", bPath+"/f4")
		b.waitLinked("newer", bPath+"/sub/f3")
		a.remove(aPath + "/f4")
		b.waitGone(bPath + "/f4")

		a.remove(aPath + "/sub/f3")
		b.waitGone(bPath + "/sub/f3")
		b.waitContent("other", bPath+"/f2")
		b.eventually("the record goes with the last name", func() error {
			resp, err := b.client.KvGet(requestContext(t), &filer_pb.KvGetRequest{Key: id})
			if err == nil && (resp.Error != "" || len(resp.Value) > 0) {
				err = fmt.Errorf("%d bytes left, %s", len(resp.Value), resp.Error)
			}
			return err
		})
	})

	t.Run("many links at once", func(t *testing.T) {
		a, b := a.in(t), b.in(t)
		a.must(a.put(aPath+"/many/0", "many"))
		id := filer.NewHardLinkId()
		names := []string{bPath + "/many/0"}
		for i := 1; i < 30; i++ {
			a.link(aPath+"/many/0", fmt.Sprintf("%s/many/%d", aPath, i), id)
			names = append(names, fmt.Sprintf("%s/many/%d", bPath, i))
		}
		a.write(aPath+"/many/7", "changed")
		b.waitLinked("changed", names...)
	})

	if oneWay {
		t.Run("a snapshot on the target", func(t *testing.T) {
			a, b := a.in(t), b.in(t)
			a.must(a.put(aPath+"/s", "one"))
			b.waitContent("one", bPath+"/s")
			b.link(bPath+"/s", bPath+"/.snapshot/s", filer.NewHardLinkId())
			a.write(aPath+"/s", "two")
			b.waitContent("two", bPath+"/s")
			b.waitLinked("one", bPath+"/.snapshot/s")
			kept, err := b.entry(bPath + "/.snapshot/s")
			b.must(err)
			if now, err := b.entry(bPath + "/s"); err != nil || now.Attributes.Inode == kept.Attributes.Inode {
				t.Errorf("two files with inode %d, %v", kept.Attributes.Inode, err)
			}

			if strings.HasPrefix(aPath, "/buckets/") {
				return // nothing is moved into a bucket
			}
			b.must(b.put(bPath+"/moved", "one"))
			b.link(bPath+"/moved", bPath+"/.snapshot/moved", filer.NewHardLinkId())
			a.must(a.put("/unsynced/linked", "linked"))
			a.link("/unsynced/linked", "/unsynced/linked2", filer.NewHardLinkId())
			a.rename("/unsynced/linked", aPath+"/moved")
			b.waitContent("linked", bPath+"/moved")
			b.waitLinked("one", bPath+"/.snapshot/moved")
		})
		return
	}
	t.Run("both sides change a linked file", func(t *testing.T) {
		a, b := a.in(t), b.in(t)
		a.must(a.put(aPath+"/g1", "one"))
		a.link(aPath+"/g1", aPath+"/g2", filer.NewHardLinkId())
		b.waitLinked("one", bPath+"/g1", bPath+"/g2")
		before, err := a.entry(aPath + "/g1")
		a.must(err)

		b.write(bPath+"/g2", "from b")
		a.waitLinked("from b", aPath+"/g1", aPath+"/g2")
		b.link(bPath+"/g2", bPath+"/g3", nil)
		a.waitLinked("from b", aPath+"/g1", aPath+"/g2", aPath+"/g3")
		a.write(aPath+"/g3", "from a")
		b.waitLinked("from a", bPath+"/g1", bPath+"/g2", bPath+"/g3")
		b.remove(bPath + "/g1")
		a.waitGone(aPath + "/g1")
		a.waitLinked("from a", aPath+"/g2", aPath+"/g3")
		b.waitLinked("from a", bPath+"/g2", bPath+"/g3")
		after, err := a.entry(aPath + "/g2")
		a.must(err)
		if before.Attributes.Inode != after.Attributes.Inode || string(before.HardLinkId) != string(after.HardLinkId) {
			t.Errorf("inode %d link %x became %d and %x", before.Attributes.Inode, before.HardLinkId, after.Attributes.Inode, after.HardLinkId)
		}
	})
}

// One side writes a linked file through a name that the other side deletes or
// replaces: the write reaches the file, and the name stays as the other left it.
func TestNameReplacedOnTheOtherSide(t *testing.T) {
	a, b := startCluster(t, "a", t.TempDir(), ""), startCluster(t, "b", t.TempDir(), "")
	names := []string{"gone/deleted", "replaced", "taken"}
	for _, name := range names {
		a.must(a.put("/data/"+name, "one"))
		a.link("/data/"+name, "/data/linked/"+name, filer.NewHardLinkId())
	}
	running := startSync(t, a, b, "/data", "/copy", false)
	for _, name := range names {
		b.waitLinked("one", "/copy/"+name, "/copy/linked/"+name)
	}
	running.stop()

	a.write("/data/gone/deleted", "two")
	b.remove("/copy/gone/deleted")
	b.remove("/copy/gone")
	b.must(b.put("/copy/gone", "a file now"))
	running = startSync(t, b, a, "/copy", "/data", true) // else a may send the name again first
	a.waitContent("a file now", "/data/gone")
	running.stop()

	a.write("/data/replaced", "two")
	b.remove("/copy/replaced")
	b.must(b.put("/copy/replaced", "another file"))
	a.must(a.put("/unsynced/other", "older than the write"))
	other, err := a.entry("/unsynced/other")
	a.must(err)
	a.update("/data/taken", func(entry *filer_pb.Entry) {
		entry.HardLinkId, entry.HardLinkCounter = nil, 0
		entry.Attributes, entry.Chunks, entry.Content = other.Attributes, other.Chunks, other.Content
	})
	b.write("/copy/linked/taken", "two")
	linked, err := b.entry("/copy/linked/gone/deleted")
	b.must(err)
	ownName := fmt.Sprintf("/copy/.sync-%x-", linked.HardLinkId)
	b.must(b.put(ownName+"0", "not of the sync"))
	startSync(t, a, b, "/data", "/copy", false)
	for _, c := range []struct {
		*cluster
		dir string
	}{{a, "/data"}, {b, "/copy"}} {
		c.waitContent("two", c.dir+"/linked/gone/deleted", c.dir+"/linked/replaced", c.dir+"/linked/taken")
		c.waitContent("another file", c.dir+"/replaced")
		c.waitContent("older than the write", c.dir+"/taken")
	}
	time.Sleep(3 * time.Second) // nothing comes later that changes a name back
	b.waitContent("another file", "/copy/replaced")
	b.waitContent("not of the sync", ownName+"0")
	b.waitGone(ownName + "1")
	a.waitContent("a file now", "/data/gone")
	b.waitContent("a file now", "/copy/gone")
	for _, name := range names {
		b.eventually(name+" has one name left", func() error {
			entry, err := b.entry("/copy/linked/" + name)
			if err == nil && entry.HardLinkCounter != 1 {
				err = fmt.Errorf("%d names", entry.HardLinkCounter)
			}
			return err
		})
	}
}

// A replay leaves a newer file that the target has put at a name alone.
func TestReplayOverNewerFiles(t *testing.T) {
	a, b := startCluster(t, "a", t.TempDir(), ""), startCluster(t, "b", t.TempDir(), "")
	a.must(a.put("/data/first", "one"))
	a.link("/data/first", "/data/second", filer.NewHardLinkId())
	a.link("/data/first", "/data/third", nil)
	running := startSync(t, a, b, "/data", "/copy", true)
	b.waitLinked("one", "/copy/first", "/copy/second", "/copy/third")
	running.stop()

	for _, name := range []string{"first", "second"} {
		b.must(b.put("/unsynced/"+name, "newer"))
		newer, err := b.entry("/unsynced/" + name)
		b.must(err)
		b.update("/copy/"+name, func(entry *filer_pb.Entry) {
			entry.HardLinkId, entry.HardLinkCounter = nil, 0
			entry.Attributes, entry.Chunks, entry.Content = newer.Attributes, newer.Chunks, newer.Content
		})
	}
	a.must(a.put("/data/last", "last"))
	startSync(t, a, b, "/data", "/copy", true, "-a.fromTsMs=1")
	b.waitContent("last", "/copy/last")
	b.waitContent("newer", "/copy/first", "/copy/second")
	b.waitContent("one", "/copy/third")
}

// Without deletes a write comes as a create, and still reaches the other names.
func TestWriteThroughAReplacedNameWithoutDeletes(t *testing.T) {
	a, b := startCluster(t, "a", t.TempDir(), ""), startCluster(t, "b", t.TempDir(), "")
	a.must(a.put("/data/first", "one"))
	a.link("/data/first", "/data/second", filer.NewHardLinkId())
	running := startSync(t, a, b, "/data", "/copy", true, "-b.doDeleteFiles=false")
	b.waitLinked("one", "/copy/first", "/copy/second")
	running.stop()

	a.write("/data/first", "two")
	b.remove("/copy/first")
	b.must(b.put("/copy/first", "another file"))
	a.must(a.put("/data/last", "last"))
	startSync(t, a, b, "/data", "/copy", true, "-b.doDeleteFiles=false")
	b.waitContent("last", "/copy/last")
	b.waitContent("two", "/copy/second")
	b.waitContent("another file", "/copy/first")
}

// Two copies of a directory on one cluster are two sets of files.
func TestTwoCopiesDoNotShareLinks(t *testing.T) {
	a, b := startCluster(t, "a", t.TempDir(), ""), startCluster(t, "b", t.TempDir(), "")
	a.must(a.put("/data/f1", "one"))
	a.link("/data/f1", "/data/f2", filer.NewHardLinkId())
	startSync(t, a, b, "/data", "/copy1", true)
	startSync(t, a, b, "/data", "/copy2", true)
	first := b.waitLinked("one", "/copy1/f1", "/copy1/f2")
	second := b.waitLinked("one", "/copy2/f1", "/copy2/f2")
	if string(first) == string(second) {
		t.Errorf("both copies are one file: %x", first)
	}
	b.write("/copy1/f1", "changed in one copy")
	b.waitLinked("one", "/copy2/f1", "/copy2/f2")
}

// A sync that starts late finds names gone that the events before wrote through.
func TestLateSyncAndReplay(t *testing.T) {
	for _, bPath := range []string{"/data", "/copy"} {
		t.Run(bPath, func(t *testing.T) {
			t.Parallel()
			a, b := startCluster(t, "a", t.TempDir(), ""), startCluster(t, "b", t.TempDir(), "")
			a.must(a.put("/data/f1", "one"))
			a.link("/data/f1", "/data/f2", filer.NewHardLinkId())
			a.link("/data/f1", "/data/f3", nil)
			running := startSync(t, a, b, "/data", bPath, false)
			b.waitLinked("one", bPath+"/f1", bPath+"/f2", bPath+"/f3")
			a.must(a.put("/data/h1", "one"))
			b.waitContent("one", bPath+"/h1")
			running.stop()

			a.link("/data/h1", "/data/h2", filer.NewHardLinkId())
			b.write(bPath+"/h1", "newer")
			a.write("/data/f1", "two")
			a.remove("/data/f1")
			a.must(a.put("/data/g1", "gone"))
			a.link("/data/g1", "/data/g2", filer.NewHardLinkId())
			a.write("/data/g1", "kept")
			a.remove("/data/g1")
			a.must(a.put("/data/g1", "another file"))
			running = startSync(t, a, b, "/data", bPath, false)
			b.waitContent("another file", bPath+"/g1")
			id := b.waitLinked("two", bPath+"/f2", bPath+"/f3")
			b.waitLinked("kept", bPath+"/g2")
			a.waitLinked("newer", "/data/h1", "/data/h2")
			b.waitLinked("newer", bPath+"/h1", bPath+"/h2")
			before, err := b.entry(bPath + "/f2")
			b.must(err)
			running.stop()

			a.must(a.put("/data/last", "last"))
			startSync(t, a, b, "/data", bPath, false, "-a.fromTsMs=1", "-b.fromTsMs=1")
			b.waitContent("last", bPath+"/last")
			time.Sleep(5 * time.Second) // chunks nothing holds are deleted later
			if again := b.waitLinked("two", bPath+"/f2", bPath+"/f3"); string(again) != string(id) {
				t.Errorf("a replay changed link %x to %x", id, again)
			}
			if after, err := b.entry(bPath + "/f2"); err != nil || after.Attributes.Inode != before.Attributes.Inode {
				t.Errorf("a replay changed inode %d to %d, %v", before.Attributes.Inode, after.GetAttributes().GetInode(), err)
			}
			b.waitLinked("kept", bPath+"/g2")
			b.waitContent("another file", bPath+"/g1")
			b.waitGone(bPath + "/f1")
			a.waitLinked("two", "/data/f2", "/data/f3")
			a.waitLinked("kept", "/data/g2")
		})
	}
}

// leveldb3 keeps the links of a bucket in the bucket: a name in another one
// arrives as a file of its own, and does not hold up the sync.
func TestLinkAcrossBuckets(t *testing.T) {
	a := startCluster(t, "a", t.TempDir(), "")
	bDir := t.TempDir()
	b := startCluster(t, "b", bDir, fmt.Sprintf(leveldb3Toml, bDir))
	a.must(a.put("/buckets/first/f1", "one"))
	a.link("/buckets/first/f1", "/buckets/second/f2", filer.NewHardLinkId())
	startSync(t, a, b, "/buckets", "/buckets", true)
	b.waitContent("one", "/buckets/first/f1", "/buckets/second/f2")
	a.write("/buckets/first/f1", "two")
	// the names share their content on a: a sync that is behind would find "three" for f1 too
	b.waitContent("two", "/buckets/first/f1")
	a.write("/buckets/second/f2", "three")
	b.waitContent("two", "/buckets/first/f1")
	b.waitContent("three", "/buckets/second/f2")
	b.waitContent("two", "/buckets/first/f1")
	first, err := b.entry("/buckets/first/f1")
	b.must(err)
	second, err := b.entry("/buckets/second/f2")
	b.must(err)
	if len(second.HardLinkId) > 0 && string(first.HardLinkId) == string(second.HardLinkId) {
		t.Errorf("both buckets have link %x", first.HardLinkId)
	}
}
