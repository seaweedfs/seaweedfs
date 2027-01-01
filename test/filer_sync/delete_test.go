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

// A delete takes what the source has deleted, not what the target got meanwhile.
func TestDeleteOfAFolderWrittenToOnTheOtherSide(t *testing.T) {
	const bucket = "/buckets/records"
	a, b := startCluster(t, "a", t.TempDir(), ""), startCluster(t, "b", t.TempDir(), "")
	folders := []string{"/empty", "/written", "/marker", "/locked", "/unlocked"}
	a.must(a.put(bucket+"/first", "one"))
	a.update(bucket, func(entry *filer_pb.Entry) {
		entry.Extended = map[string][]byte{s3_constants.ExtObjectLockEnabledKey: []byte(s3_constants.ObjectLockEnabled)}
	})
	for _, folder := range folders {
		a.must(a.put(bucket+folder+"/old", "one"))
	}
	running := startSync(t, a, b, "/", "/", false)
	b.waitContent("one", bucket+"/first")
	for _, folder := range folders {
		b.waitContent("one", bucket+folder+"/old")
	}
	b.eventually("the bucket has Object Lock", func() error {
		entry, err := b.entry(bucket)
		if err == nil && len(entry.Extended[s3_constants.ExtObjectLockEnabledKey]) == 0 {
			err = filer_pb.ErrNotFound
		}
		return err
	})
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

	startSync(t, a, b, "/", "/", false)
	b.waitGone(bucket + "/empty")
	b.waitGone(bucket + "/unlocked")
	for _, folder := range folders {
		b.waitGone(bucket + folder + "/old")
		// it waits for the delete of the folder
		a.must(a.put(bucket+folder+"/last", "three"))
		b.waitContent("three", bucket+folder+"/last")
	}
	b.waitContent("two", bucket+"/written/new/deep", bucket+"/locked/new")
	a.waitContent("two", bucket+"/written/new/deep", bucket+"/locked/new")
	entry, err := b.entry(bucket + "/marker")
	b.must(err)
	if len(entry.Extended[s3_constants.ExtRetentionUntilDateKey]) == 0 {
		t.Errorf("the locked folder was deleted and made again: %v", entry)
	}
}
