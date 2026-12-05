//go:build tikv

package tikv

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A listing removes the entries it finds expired, so it has to judge them as
// the filer does. An overwrite keeps an S3 object's Crtime and moves its mtime,
// which its TTL counts from, and a directory never expires.
func TestListingExpiresAnEntryAsTheFilerDoes(t *testing.T) {
	store, _ := newStoreWithUnreachableReads(t)
	dir := util.FullPath("/buckets/cam/day1")
	ctx := context.Background()
	old, recent := time.Now().Add(-2*time.Hour), time.Now().Add(-time.Minute)
	s3Object := map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
	for _, entry := range []*filer.Entry{
		{FullPath: dir.Child("expired-file"), Attr: filer.Attr{Crtime: old, Mtime: old, Mode: 0644, TtlSec: 3600}},
		{FullPath: dir.Child("expired-object"), Attr: filer.Attr{Crtime: old, Mtime: old, Mode: 0644, TtlSec: 3600}, Extended: s3Object},
		{FullPath: dir.Child("overwritten-object"), Attr: filer.Attr{Crtime: old, Mtime: recent, Mode: 0644, TtlSec: 3600}, Extended: s3Object},
		{FullPath: dir.Child("subdir"), Attr: filer.Attr{Crtime: old, Mtime: old, Mode: os.ModeDir | 0755, TtlSec: 3600}},
	} {
		if err := store.InsertEntry(ctx, entry); err != nil {
			t.Fatalf("InsertEntry %s: %v", entry.FullPath, err)
		}
	}

	var names []string
	if _, err := store.ListDirectoryEntries(ctx, dir, "", true, 100, func(entry *filer.Entry) (bool, error) {
		names = append(names, entry.Name())
		return true, nil
	}); err != nil {
		t.Fatalf("ListDirectoryEntries: %v", err)
	}
	if len(names) != 2 || names[0] != "overwritten-object" || names[1] != "subdir" {
		t.Fatalf("listed %v, want [overwritten-object subdir]", names)
	}
	for name, kept := range map[string]bool{"expired-file": false, "expired-object": false, "overwritten-object": true, "subdir": true} {
		_, err := store.FindEntry(ctx, dir.Child(name))
		if kept && err != nil {
			t.Fatalf("%s is gone after the listing: %v", name, err)
		}
		if !kept && err != filer_pb.ErrNotFound {
			t.Fatalf("%s after the listing: %v, want it removed", name, err)
		}
	}
}
