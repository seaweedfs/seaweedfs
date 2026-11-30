package filer

import (
	"context"
	"errors"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// wholeBucketStore drops a deleted bucket's entries in one call, the way
// leveldb3 and the SQL stores with a table per bucket do.
type wholeBucketStore struct {
	*hookedStore
	mu      sync.Mutex
	dropped []util.FullPath
}

func (s *wholeBucketStore) OnBucketCreation(string) {}
func (s *wholeBucketStore) OnBucketDeletion(string) {}
func (s *wholeBucketStore) CanDropWholeBucket() bool {
	return true
}

func (s *wholeBucketStore) DeleteFolderChildren(ctx context.Context, p util.FullPath) error {
	s.mu.Lock()
	s.dropped = append(s.dropped, p)
	s.mu.Unlock()
	return s.hookedStore.DeleteFolderChildren(ctx, p)
}

func (s *wholeBucketStore) droppedFolders() []util.FullPath {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]util.FullPath(nil), s.dropped...)
}

func newFilerOnWholeBucketStore(t *testing.T) (*Filer, *wholeBucketStore, *collectionDeleteMaster) {
	t.Helper()
	f, store, master := newFilerWithFakeMaster(t)
	bucketStore := &wholeBucketStore{hookedStore: store}
	f.Store = NewFilerStoreWrapper(bucketStore)
	return f, bucketStore, master
}

func seedObject(t *testing.T, store *wholeBucketStore, path util.FullPath) {
	t.Helper()
	if err := store.InsertEntry(context.Background(), &Entry{
		FullPath: path,
		Attr:     Attr{Mode: 0644},
	}); err != nil {
		t.Fatalf("seed object %s: %v", path, err)
	}
}

// A non-recursive delete of a bucket that still holds objects is refused on a
// store that drops whole buckets, as on every other store. rmdir on a mount,
// fs.rm without -r and an HTTP DELETE without recursive=true all send one.
// The store's whole-bucket drop used to skip the listing that refuses it, so
// the delete went through: the objects' entries went with the bucket, then the
// bucket's collection was deleted, volumes and all.
func TestNonRecursiveDeleteKeepsNonEmptyBucketOnWholeBucketStore(t *testing.T) {
	f, store, master := newFilerOnWholeBucketStore(t)
	seedBucket(t, store.hookedStore, "/buckets/photos")
	seedObject(t, store, "/buckets/photos/cat.jpg")

	err := f.DeleteEntryMetaAndData(context.Background(), "/buckets/photos", false, false, true, false, nil, time.Time{})
	if !errors.Is(err, ErrNonEmptyFolder) {
		t.Fatalf("non-recursive delete of a non-empty bucket = %v, want ErrNonEmptyFolder", err)
	}

	for _, p := range []string{"/buckets/photos", "/buckets/photos/cat.jpg"} {
		if store.getEntry(p) == nil {
			t.Errorf("%s is gone after the refused delete", p)
		}
	}
	if dropped := store.droppedFolders(); len(dropped) != 0 {
		t.Errorf("the refused delete dropped %v", dropped)
	}
	select {
	case call := <-master.calls:
		t.Errorf("the refused delete deleted collection %q", call.name)
	default:
	}
}

// An empty bucket still goes the store's way: one drop of the bucket, which
// also frees whatever the store keeps per bucket, then its collection.
func TestNonRecursiveDeleteDropsEmptyBucketOnWholeBucketStore(t *testing.T) {
	f, store, master := newFilerOnWholeBucketStore(t)
	seedBucket(t, store.hookedStore, "/buckets/empty")

	if err := f.DeleteEntryMetaAndData(context.Background(), "/buckets/empty", false, false, true, false, nil, time.Time{}); err != nil {
		t.Fatalf("non-recursive delete of an empty bucket: %v", err)
	}

	if store.getEntry("/buckets/empty") != nil {
		t.Error("the bucket entry is still there")
	}
	if got, want := store.droppedFolders(), []util.FullPath{"/buckets/empty"}; !reflect.DeepEqual(got, want) {
		t.Errorf("dropped %v, want %v", got, want)
	}
	select {
	case call := <-master.calls:
		if call.name != "empty" {
			t.Errorf("CollectionDelete = %q, want %q", call.name, "empty")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("CollectionDelete never reached the master")
	}
}

// A recursive delete keeps the shortcut: the store drops the bucket with its
// objects, without the filer walking them first.
func TestRecursiveDeleteDropsNonEmptyBucketOnWholeBucketStore(t *testing.T) {
	f, store, master := newFilerOnWholeBucketStore(t)
	seedBucket(t, store.hookedStore, "/buckets/logs")
	if err := store.InsertEntry(context.Background(), &Entry{
		FullPath: "/buckets/logs/2026",
		Attr:     Attr{Mode: os.ModeDir | 0755},
	}); err != nil {
		t.Fatalf("seed directory: %v", err)
	}
	seedObject(t, store, "/buckets/logs/2026/app.log")

	if err := f.DeleteEntryMetaAndData(context.Background(), "/buckets/logs", true, false, true, false, nil, time.Time{}); err != nil {
		t.Fatalf("recursive delete of a non-empty bucket: %v", err)
	}

	for _, p := range []string{"/buckets/logs", "/buckets/logs/2026", "/buckets/logs/2026/app.log"} {
		if store.getEntry(p) != nil {
			t.Errorf("%s is still there", p)
		}
	}
	if got, want := store.droppedFolders(), []util.FullPath{"/buckets/logs"}; !reflect.DeepEqual(got, want) {
		t.Errorf("dropped %v, want the bucket alone, without a walk of its children: %v", got, want)
	}
	select {
	case call := <-master.calls:
		if call.name != "logs" {
			t.Errorf("CollectionDelete = %q, want %q", call.name, "logs")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("CollectionDelete never reached the master")
	}
}
