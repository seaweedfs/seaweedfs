package arangodb

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/arangodb/go-driver"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// namedCollection notes that its indices were made.
type namedCollection struct {
	driver.Collection
	name    string
	indices *[]string
}

func (c namedCollection) Name() string { return c.name }

// Indexes are those of a collection the filer made, but for "audit".
func (c namedCollection) Indexes(context.Context) ([]driver.Index, error) {
	if c.name == "audit" {
		return []driver.Index{namedIndex{name: "mine"}}, nil
	}
	return []driver.Index{namedIndex{name: "primary"}, namedIndex{name: "directory_name_multi"}}, nil
}

type namedIndex struct {
	driver.Index
	name string
}

func (i namedIndex) UserName() string { return i.name }

func (c namedCollection) EnsurePersistentIndex(context.Context, []string, *driver.EnsurePersistentIndexOptions) (driver.Index, bool, error) {
	if !slices.Contains(*c.indices, c.name) {
		*c.indices = append(*c.indices, c.name)
	}
	return nil, true, nil
}

func (c namedCollection) EnsureTTLIndex(ctx context.Context, _ string, _ int, _ *driver.EnsureTTLIndexOptions) (driver.Index, bool, error) {
	return nil, true, ctx.Err()
}

// transactionDatabase holds collections and notes with which of them a
// transaction is begun, and whose indices were made by then.
type transactionDatabase struct {
	driver.Database
	names           []string
	indices         []string
	writes, indexed []string
	looked          int // for a collection to make
}

func (d *transactionDatabase) Collection(_ context.Context, name string) (driver.Collection, error) {
	if !slices.Contains(d.names, name) {
		return nil, driver.ArangoError{HasError: true, Code: 404}
	}
	return namedCollection{name: name, indices: &d.indices}, nil
}

func (d *transactionDatabase) CreateCollection(ctx context.Context, name string, _ *driver.CreateCollectionOptions) (driver.Collection, error) {
	d.names = append(d.names, name)
	return d.Collection(ctx, name)
}

func (d *transactionDatabase) CollectionExists(_ context.Context, name string) (bool, error) {
	d.looked++
	return slices.Contains(d.names, name), nil
}

func (d *transactionDatabase) Collections(ctx context.Context) (collections []driver.Collection, err error) {
	for _, name := range d.names {
		c, _ := d.Collection(ctx, name)
		collections = append(collections, c)
	}
	return collections, nil
}

func (d *transactionDatabase) BeginTransaction(_ context.Context, collections driver.TransactionCollections, _ *driver.BeginTransactionOptions) (driver.TransactionID, error) {
	d.writes, d.indexed = collections.Exclusive, slices.Clone(d.indices)
	return "1", nil
}

// The collection of a bucket can have another name than the bucket, and this
// filer may not have used the bucket yet. Its first use waits for a transaction
// that holds the collection, so it comes before.
func TestTransactionCanWriteToEveryBucket(t *testing.T) {
	database := &transactionDatabase{names: []string{"_users", "audit", KVMETA_COLLECTION, DEFAULT_COLLECTION, "my_bucket", "unused"}}
	store := &ArangodbStore{database: database, buckets: map[string]driver.Collection{}}
	ctx := context.Background()
	for _, path := range []util.FullPath{"/dir/file", "/buckets/my.bucket/file"} {
		if _, err := store.extractBucketCollection(ctx, path, true); err != nil {
			t.Fatal(err)
		}
	}
	database.indices = nil

	if _, err := store.BeginTransaction(ctx); err != nil {
		t.Fatal(err)
	}
	if want := []string{KVMETA_COLLECTION, DEFAULT_COLLECTION, "my_bucket", "unused"}; !slices.Equal(database.writes, want) {
		t.Errorf("the transaction can write to %q, want %q", database.writes, want)
	}
	if want := []string{"unused"}; !slices.Equal(database.indexed, want) {
		t.Errorf("used for the first time before the transaction: %q, want %q", database.indexed, want)
	}
}

// Two transactions that begin at once after a restart both miss a collection in
// the cache. It is made once: the second has to find it under the write lock.
func TestCollectionIsMadeOnce(t *testing.T) {
	database := &transactionDatabase{names: []string{"unused"}}
	store := &ArangodbStore{database: database, buckets: map[string]driver.Collection{}}

	// both wait for the cache and then look at it together, before either can
	// make the collection
	store.mu.Lock()
	done := make(chan error)
	for range 2 {
		go func() {
			_, err := store.ensureBucket(context.Background(), "unused")
			done <- err
		}()
	}
	time.Sleep(100 * time.Millisecond)
	store.mu.Unlock()

	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if database.looked != 1 {
		t.Errorf("made %d times", database.looked)
	}
}

// A collection whose indices were not all made, as the request that used it was
// cancelled, gets them with the next use.
func TestUnfinishedCollectionIsNotKept(t *testing.T) {
	database := &transactionDatabase{names: []string{"bucket"}}
	store := &ArangodbStore{database: database, buckets: map[string]driver.Collection{}}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.ensureBucket(cancelled, "bucket"); err == nil {
		t.Fatal("no error without the TTL index")
	}
	if _, err := store.ensureBucket(context.Background(), "bucket"); err != nil {
		t.Fatal(err)
	}
	if database.looked != 2 {
		t.Error("the collection is used without its TTL index")
	}
}

// Any name can be read or deleted from, which makes no collection for it and no
// index in a collection of someone else.
func TestOnlyWritesMakeTheCollectionOfABucket(t *testing.T) {
	database := &transactionDatabase{names: []string{"audit", "on_disk"}}
	store := &ArangodbStore{database: database, buckets: map[string]driver.Collection{}}
	ctx := context.Background()
	for _, bucket := range []string{"unknown", "audit"} {
		path := util.FullPath("/buckets/" + bucket + "/dir/file")
		if _, err := store.FindEntry(ctx, path); err != filer_pb.ErrNotFound {
			t.Errorf("find in %s: %v", bucket, err)
		}
		if names := listNames(t, store, util.FullPath("/buckets/"+bucket), ""); len(names) != 0 {
			t.Errorf("listed %v in %s", names, bucket)
		}
		if err := store.DeleteEntry(ctx, path); err != nil {
			t.Errorf("delete in %s: %v", bucket, err)
		}
		if err := store.DeleteFolderChildren(ctx, "/buckets/"+util.FullPath(bucket)+"/dir"); err != nil {
			t.Errorf("delete a folder in %s: %v", bucket, err)
		}
		store.OnBucketDeletion(bucket)
	}
	if len(database.names) != 2 || len(database.indices) != 0 || len(store.buckets) != 0 {
		t.Errorf("collections %v, indices made in %v, kept %v", database.names, database.indices, store.buckets)
	}

	if c, err := store.extractBucketCollection(ctx, "/buckets/on.disk/file", false); err != nil || c.Name() != "on_disk" {
		t.Errorf("a bucket on disk: %v", err)
	}
	if _, err := store.extractBucketCollection(ctx, "/buckets/new/file", true); err != nil || !slices.Contains(database.names, "new") {
		t.Errorf("the first write: %v", err)
	}
}

func TestTransactionInBuckets(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	for _, bucket := range []string{"plain", "my.bucket", "2024-data"} {
		insertTestEntry(t, store, "/buckets/"+bucket+"/file")
	}
	// as after a restart
	clear(store.buckets)

	ctx, err := store.BeginTransaction(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	for _, bucket := range []string{"plain", "my.bucket", "2024-data"} {
		if err := store.InsertEntry(ctx, &filer.Entry{FullPath: util.FullPath("/buckets/" + bucket + "/moved")}); err != nil {
			t.Errorf("insert into %s: %v", bucket, err)
		}
		if err := store.DeleteEntry(ctx, util.FullPath("/buckets/"+bucket+"/file")); err != nil {
			t.Errorf("delete from %s: %v", bucket, err)
		}
	}
	if err := store.CommitTransaction(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	for _, bucket := range []string{"plain", "my.bucket", "2024-data"} {
		if n := countDocuments(t, store, bucket); n != 1 {
			t.Errorf("%d entries in %s, want the moved one", n, bucket)
		}
	}
}
