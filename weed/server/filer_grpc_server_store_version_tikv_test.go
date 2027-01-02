//go:build tikv

package weed_server

import (
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// The transaction that stores a version reads what it needs with one request: the version,
// the directory of the versions, the folder of the object, the bucket, and the version that
// is the latest so far. The gateway names that one if it has read the directory.
func TestAVersionIsLookedUpWithOneRequest(t *testing.T) {
	fs, store, reads := countedTikvServer(t)
	fs.filer.DirBucketsPath = "/buckets"
	for i, dir := range []string{"/buckets", "/buckets/bucket", "/buckets/bucket/k"} {
		if err := store.InsertEntry(t.Context(), newDirectoryEntry(dir, uint64(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(filer_pb.RequireBucketKey, "true"))
	var versions *filer.Entry
	for i, tc := range []struct {
		name  string
		seen  bool // by the gateway
		reads int64
	}{
		{"the first version", true, 1},
		{"one more", true, 1},
		{"a delete marker", false, 2},
	} {
		req := versionPut(versionNames[i])
		if tc.seen {
			ifVersionsAre(req, versions.ToProtoEntry())
		}
		before := reads.sent.Load()
		if resp, err := fs.ObjectTransaction(ctx, req); err != nil || resp.Error != "" {
			t.Fatalf("%s: %v, %v", tc.name, resp, err)
		}
		if sent := reads.sent.Load() - before; sent != tc.reads {
			t.Errorf("%s: the transaction sent %d reads, want %d", tc.name, sent, tc.reads)
		}
		var err error
		if versions, err = store.FindEntry(t.Context(), versionsOfObject); err != nil {
			t.Fatal(err)
		}
		if latest := versions.Extended[s3_constants.ExtLatestVersionFileNameKey]; string(latest) != versionNames[i] {
			t.Errorf("%s: the latest version is %s", tc.name, latest)
		}
	}
}

// The names of a linked file share one record, which the time goes into.
func TestAVersionThatIsLinkedGetsTheTimeToo(t *testing.T) {
	fs, store, _ := countedTikvServer(t)
	filer.CountLinksForTesting(fs.filer)
	fs.filer.DirBucketsPath = "/buckets"
	for i, dir := range []string{"/buckets", "/buckets/bucket", "/buckets/bucket/k"} {
		if err := store.InsertEntry(t.Context(), newDirectoryEntry(dir, uint64(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	put := func(name string) {
		if resp, err := fs.ObjectTransaction(t.Context(), versionPut(name)); err != nil || resp.Error != "" {
			t.Fatalf("%v, %v", resp, err)
		}
	}
	put(versionNames[0])
	if resp, err := fs.LinkEntry(t.Context(), &filer_pb.LinkEntryRequest{OldDirectory: versionsOfObject, OldName: versionNames[0], NewDirectory: "/buckets/bucket/k", NewName: "link"}); err != nil || resp.GetCreated().GetError() != "" {
		t.Fatalf("%v, %v", resp, err)
	}
	put(versionNames[1])
	versions, err := fs.filer.FindEntry(t.Context(), versionsOfObject)
	if err != nil || string(versions.Extended[s3_constants.ExtLatestVersionFileNameKey]) != versionNames[1] {
		t.Errorf("%v, %v: the latest version is not the new one", versions, err)
	}
	for _, name := range []util.FullPath{versionsOfObject + "/" + util.FullPath(versionNames[0]), "/buckets/bucket/k/link"} {
		entry, err := fs.filer.FindEntry(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		if since := entry.Extended[s3_constants.ExtNoncurrentSinceNsKey]; string(since) != "777" || entry.HardLinkCounter != 2 {
			t.Errorf("%s is noncurrent since %q and has %d names", name, since, entry.HardLinkCounter)
		}
	}
}
