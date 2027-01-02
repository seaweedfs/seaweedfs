package filer_sync

import (
	"strconv"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func (c *cluster) removeAll(path string) {
	c.t.Helper()
	dir, name := util.FullPath(path).DirAndName()
	c.must(filer_pb.DoRemove(requestContext(c.t), c.client, dir, name, true, true, false, false, nil))
}

// lock puts the entry at path under a retention, as a PUT of a locked object does.
func (c *cluster) lock(path string) {
	c.t.Helper()
	c.update(path, func(entry *filer_pb.Entry) {
		if entry.Extended == nil {
			entry.Extended = map[string][]byte{}
		}
		entry.Extended[s3_constants.ExtObjectLockModeKey] = []byte(s3_constants.RetentionModeCompliance)
		entry.Extended[s3_constants.ExtRetentionUntilDateKey] = []byte(strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10))
		entry.Attributes.Mtime, entry.Attributes.MtimeNs = time.Now().Unix(), int32(time.Now().Nanosecond())
	})
}

// waitObjectLock waits until the bucket is there with Object Lock enabled.
func (c *cluster) waitObjectLock(bucket string) {
	c.t.Helper()
	c.eventually("the bucket has Object Lock", func() error {
		entry, err := c.entry(bucket)
		if err == nil && len(entry.Extended[s3_constants.ExtObjectLockEnabledKey]) == 0 {
			err = filer_pb.ErrNotFound
		}
		return err
	})
}

func (c *cluster) enableObjectLock(bucket string) {
	c.t.Helper()
	c.update(bucket, func(entry *filer_pb.Entry) {
		entry.Extended = map[string][]byte{s3_constants.ExtObjectLockEnabledKey: []byte(s3_constants.ObjectLockEnabled)}
	})
}

// A delete takes what the source has deleted, not what the target got meanwhile.
func TestDeleteOfAFolderWrittenToOnTheOtherSide(t *testing.T) {
	const bucket = "/buckets/records"
	a, b := startCluster(t, "a", t.TempDir(), ""), startCluster(t, "b", t.TempDir(), "")
	folders := []string{"/empty", "/written", "/marker", "/locked", "/unlocked"}
	a.must(a.put(bucket+"/first", "one"))
	a.enableObjectLock(bucket)
	for _, folder := range folders {
		a.must(a.put(bucket+folder+"/old", "one"))
	}
	running := startSync(t, a, b, "/", "/", false)
	b.waitContent("one", bucket+"/first")
	for _, folder := range folders {
		b.waitContent("one", bucket+folder+"/old")
	}
	b.waitObjectLock(bucket)
	running.stop()

	for _, folder := range folders[:3] {
		a.remove(bucket + folder + "/old")
		a.remove(bucket + folder)
	}
	for _, folder := range folders[3:] {
		a.removeAll(bucket + folder)
	}
	b.must(b.put(bucket+"/written/new/deep", "two"))
	b.lock(bucket + "/marker")
	b.must(b.put(bucket+"/locked/new", "two"))
	b.lock(bucket + "/locked/new")
	b.must(b.put(bucket+"/unlocked/new", "two"))

	// Both ways at once, the file in unlocked can get to a before it is deleted
	// here: a makes the folder for it again, which then comes back to b.
	running = startSync(t, a, b, "/", "/", true)
	b.waitGone(bucket + "/empty")
	b.waitGone(bucket + "/unlocked")
	for _, folder := range folders {
		b.waitGone(bucket + folder + "/old")
		// it waits for the delete of the folder
		a.must(a.put(bucket+folder+"/last", "three"))
		b.waitContent("three", bucket+folder+"/last")
	}
	running.stop()

	startSync(t, a, b, "/", "/", false)
	b.waitContent("two", bucket+"/written/new/deep", bucket+"/locked/new")
	a.waitContent("two", bucket+"/written/new/deep", bucket+"/locked/new")
	entry, err := b.entry(bucket + "/marker")
	b.must(err)
	if len(entry.Extended[s3_constants.ExtRetentionUntilDateKey]) == 0 {
		t.Errorf("the locked folder was deleted and made again: %v", entry)
	}
}

// The name of a folder that the target keeps is used again on the source: the
// sync goes on, and the target still has what it kept.
func TestKeptFolderWhoseNameIsUsedAgain(t *testing.T) {
	const bucket = "/buckets/records"
	a, b := startCluster(t, "a", t.TempDir(), ""), startCluster(t, "b", t.TempDir(), "")
	folders := []string{"/file", "/moved-file", "/moved-folder", "/moved-on", "/marker", "/replaced"}
	a.must(a.put(bucket+"/first", "one"))
	a.enableObjectLock(bucket)
	for _, folder := range folders {
		a.must(a.put(bucket+folder+"/old", "one"))
		a.must(a.put(bucket+"/f"+folder, "one"))
		a.must(a.put(bucket+"/d"+folder+"/x/y", "one"))
	}
	running := startSync(t, a, b, "/", "/", false)
	for _, folder := range folders {
		b.waitContent("one", bucket+folder+"/old", bucket+"/f"+folder, bucket+"/d"+folder+"/x/y")
	}
	b.waitObjectLock(bucket)
	running.stop()

	for _, folder := range folders {
		a.remove(bucket + folder + "/old")
		if folder != "/replaced" {
			a.remove(bucket + folder)
		}
		if folder != "/marker" {
			b.must(b.put(bucket+folder+"/new", "two"))
			b.lock(bucket + folder + "/new")
		}
	}
	b.remove(bucket + "/marker/old")
	b.lock(bucket + "/marker")
	a.must(a.put(bucket+"/file", "three"))
	a.rename(bucket+"/f/moved-file", bucket+"/moved-file")
	a.must(a.put(bucket+"/moved-on", "three"))
	a.rename(bucket+"/moved-on", bucket+"/moved-to")
	for _, folder := range []string{"/moved-folder", "/marker", "/replaced"} {
		a.rename(bucket+"/d"+folder, bucket+folder)
	}

	startSync(t, a, b, "/", "/", false)
	for _, folder := range folders {
		// it waits for the events before it, and is not sent after one that fails
		a.must(a.put(bucket+folder+"/last", "four"))
		b.waitContent("four", bucket+folder+"/last")
		if folder != "/marker" {
			b.waitContent("two", bucket+folder+"/new")
			a.waitContent("two", bucket+folder+"/new")
		}
	}
	b.waitContent("three", bucket+"/moved-to")
	for _, folder := range []string{"/moved-folder", "/marker", "/replaced"} {
		b.waitContent("one", bucket+folder+"/x/y")
	}
	for _, path := range []string{"/marker", "/file/new", "/replaced/new"} {
		entry, err := b.entry(bucket + path)
		b.must(err)
		if len(entry.Extended[s3_constants.ExtRetentionUntilDateKey]) == 0 {
			t.Errorf("%s has lost its lock: %v", path, entry)
		}
	}
}
