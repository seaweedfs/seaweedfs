package filer

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type bucketTrackingStore struct {
	buckets map[util.FullPath]bool
	created []string
	deleted []string
}

func (s *bucketTrackingStore) GetName() string { return "bucket-tracking" }
func (s *bucketTrackingStore) Initialize(configuration util.Configuration, prefix string) error {
	return nil
}
func (s *bucketTrackingStore) InsertEntry(context.Context, *Entry) error { return nil }
func (s *bucketTrackingStore) UpdateEntry(context.Context, *Entry) error { return nil }
func (s *bucketTrackingStore) FindEntry(_ context.Context, path util.FullPath) (*Entry, error) {
	if s.buckets[path] {
		return &Entry{FullPath: path, Attr: Attr{Mode: os.ModeDir | 0755}}, nil
	}
	return nil, filer_pb.ErrNotFound
}
func (s *bucketTrackingStore) DeleteEntry(context.Context, util.FullPath) error          { return nil }
func (s *bucketTrackingStore) DeleteFolderChildren(context.Context, util.FullPath) error { return nil }
func (s *bucketTrackingStore) ListDirectoryEntries(context.Context, util.FullPath, string, bool, int64, ListEachEntryFunc) (string, error) {
	return "", nil
}
func (s *bucketTrackingStore) ListDirectoryPrefixedEntries(context.Context, util.FullPath, string, bool, int64, string, ListEachEntryFunc) (string, error) {
	return "", nil
}
func (s *bucketTrackingStore) BeginTransaction(ctx context.Context) (context.Context, error) {
	return ctx, nil
}
func (s *bucketTrackingStore) CommitTransaction(context.Context) error     { return nil }
func (s *bucketTrackingStore) RollbackTransaction(context.Context) error   { return nil }
func (s *bucketTrackingStore) KvPut(context.Context, []byte, []byte) error { return nil }
func (s *bucketTrackingStore) KvGet(context.Context, []byte) ([]byte, error) {
	return nil, ErrKvNotFound
}
func (s *bucketTrackingStore) KvBatchGet(context.Context, [][]byte) (map[string][]byte, error) {
	return map[string][]byte{}, nil
}
func (s *bucketTrackingStore) KvDelete(context.Context, []byte) error { return nil }
func (s *bucketTrackingStore) Shutdown()                              {}
func (s *bucketTrackingStore) OnBucketCreation(bucket string)         { s.created = append(s.created, bucket) }
func (s *bucketTrackingStore) OnBucketDeletion(bucket string)         { s.deleted = append(s.deleted, bucket) }
func (s *bucketTrackingStore) CanDropWholeBucket() bool               { return false }

func TestOnBucketEventsRenameIntoBucketsRootCreatesBucket(t *testing.T) {
	store := &bucketTrackingStore{buckets: map[util.FullPath]bool{"/buckets/migrated": true}}
	f := &Filer{
		DirBucketsPath: "/buckets",
		Store:          NewFilerStoreWrapper(store),
	}

	f.onBucketEvents(&filer_pb.SubscribeMetadataResponse{
		Directory: "/tmp",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "migrated", IsDirectory: true},
			NewEntry:      &filer_pb.Entry{Name: "migrated", IsDirectory: true},
			NewParentPath: "/buckets",
		},
	})

	if len(store.created) != 1 || store.created[0] != "migrated" {
		t.Fatalf("created buckets = %v, want [migrated]", store.created)
	}
	if len(store.deleted) != 0 {
		t.Fatalf("deleted buckets = %v, want []", store.deleted)
	}
}

type droppedBucketsStore struct {
	*stubFilerStore
	dropped []string
}

func (s *droppedBucketsStore) OnBucketCreation(string)        {}
func (s *droppedBucketsStore) OnBucketDeletion(bucket string) { s.dropped = append(s.dropped, bucket) }
func (s *droppedBucketsStore) CanDropWholeBucket() bool       { return true }

// A remote object that cannot be deleted does not keep what this filer has of a
// bucket that a peer deleted. The event is read again later, for the object.
func TestPeersBucketIsDroppedWithoutItsRemoteObject(t *testing.T) {
	const storageType = "stub_bucket_drop"
	defer registerStubMaker(t, storageType, &stubRemoteClient{statErr: errors.New("access denied")})()
	rs := NewFilerRemoteStorage()
	rs.storageNameToConf["cloud"] = &remote_pb.RemoteConf{Name: "cloud", Type: storageType}
	rs.mapDirectoryToRemoteStorage("/buckets/b", &remote_pb.RemoteStorageLocation{Name: "cloud", Bucket: "b", Path: "/"})

	deletedTsNs := time.Now().Add(-time.Minute).UnixNano()
	store := &droppedBucketsStore{stubFilerStore: newStubFilerStore()}
	f, savedOffset, subscribe := (&resumingPeer{responses: []*filer_pb.SubscribeMetadataResponse{
		replayEvent("/buckets", "b", "", true, deletedTsNs),
		replayEvent("/", "", "after", false, deletedTsNs+1),
	}}).follow(t, store.stubFilerStore, deletedTsNs-1)
	f.DirBucketsPath, f.Store, f.RemoteStorage, f.remoteTombstones = "/buckets", NewFilerStoreWrapper(store), rs, newRemoteDeletionTombstones()
	ctx := context.Background()
	for _, entry := range []*Entry{
		{FullPath: "/buckets/b", Attr: Attr{Mode: os.ModeDir | 0755}, CommitTsNs: deletedTsNs - 3},
		{FullPath: "/buckets/b/object", Remote: &filer_pb.RemoteEntry{RemoteSize: 7}, CommitTsNs: deletedTsNs - 2},
	} {
		if err := store.InsertEntry(ctx, entry); err != nil {
			t.Fatal(err)
		}
	}

	if err := subscribe(make(chan struct{})); err == nil {
		t.Fatal("the subscription did not end")
	}
	if _, err := store.FindEntry(ctx, "/buckets/b/object"); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Errorf("the object of the deleted bucket is still here: %v", err)
	}
	if !slices.Equal(store.dropped, []string{"b"}) {
		t.Errorf("dropped %v, want the bucket", store.dropped)
	}
	if _, err := store.FindEntry(ctx, "/after"); err != nil {
		t.Errorf("the next event was not applied: %v", err)
	}
	if got := savedOffset(); got != deletedTsNs-1 {
		t.Errorf("saved offset %d, want %d, before the event", got, deletedTsNs-1)
	}
}

func TestFilerConfReloadConcurrentReadNoRace(t *testing.T) {
	f := newTestFiler(t, newStubFilerStore(), nil)
	event := &filer_pb.SubscribeMetadataResponse{
		Directory: DirectoryEtcSeaweedFS,
		EventNotification: &filer_pb.EventNotification{
			NewEntry: &filer_pb.Entry{
				Name:    FilerConfName,
				Content: []byte(`{"locations":[{"locationPrefix":"/data/","fsync":true}]}`),
			},
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 10 {
			f.onMetadataChangeEvent(event)
		}
	}()
	ctx := context.Background()
	for i := range 10 {
		entry := &Entry{FullPath: util.FullPath(fmt.Sprintf("/data/file%d", i))}
		if err := f.CreateEntry(ctx, entry, nil, false, false, nil, false, 0); err != nil {
			t.Error(err)
		}
	}
	<-done
	if !SyncWrite(f.syncWriteContext(ctx, "/data/file")) {
		t.Fatal("expected fsync after filer.conf reload")
	}
}

func TestFilerConfConcurrentLookup(t *testing.T) {
	f := newTestFiler(t, newStubFilerStore(), nil)
	entry := &filer_pb.Entry{Content: []byte(`{"locations":[{"locationPrefix":"/data/","fsync":true}]}`)}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 10 {
			f.reloadFilerConfiguration(entry)
			if !f.FilerConf.MatchStorageRule("/data/file").GetFsync() {
				t.Error("missing reloaded rule")
			}
			f.LoadFilerConf() // no filer.conf in the store
			if f.FilerConf.MatchStorageRule("/data/file").GetFsync() {
				t.Error("stale rule after loading empty configuration")
			}
		}
	}()
	for range 100 {
		f.FilerConf.MatchStorageRule("/data/file")
	}
	<-done
}

func TestFilerConfFirstReload(t *testing.T) {
	for _, initial := range []*FilerConf{nil, {}} {
		f := &Filer{FilerConf: initial}
		f.reloadFilerConfiguration(&filer_pb.Entry{Content: []byte(`{"locations":[{"locationPrefix":"/data/","fsync":true}]}`)})
		if f.FilerConf == nil || !f.FilerConf.MatchStorageRule("/data/file").GetFsync() {
			t.Error("missing fsync rule after first reload")
		}
	}
}

// Without its file the configuration has no rules, as after a restart.
func TestFilerConfRulesGoWithTheFile(t *testing.T) {
	ctx := context.Background()
	confPath := util.NewFullPath(DirectoryEtcSeaweedFS, FilerConfName)
	rules := []byte(`{"locations":[{"locationPrefix":"/data/","fsync":true}]}`)
	conf := &filer_pb.Entry{Name: FilerConfName, Content: rules}
	hasRule := func(f *Filer) bool { return f.FilerConf.MatchStorageRule("/data/file").GetFsync() }
	start := func(t *testing.T) *Filer {
		f := newTestFiler(t, newStubFilerStore(), nil)
		if err := f.CreateEntry(ctx, &Entry{FullPath: confPath, Attr: Attr{Mode: 0644}, Content: rules}, nil, false, false, nil, false, 0); err != nil {
			t.Fatal(err)
		}
		if !hasRule(f) {
			t.Fatal("no rule after filer.conf was written")
		}
		return f
	}

	for name, path := range map[string]util.FullPath{"file deleted": confPath, "folder deleted": DirectoryEtcSeaweedFS} {
		t.Run(name, func(t *testing.T) {
			f := start(t)
			if err := f.DeleteEntryMetaAndData(ctx, path, true, false, false, false, nil, time.Time{}); err != nil {
				t.Fatal(err)
			}
			if hasRule(f) {
				t.Error("the rule of the deleted filer.conf still applies")
			}
		})
	}
	t.Run("file moved away", func(t *testing.T) {
		f := start(t)
		if err := f.Store.DeleteEntry(ctx, confPath); err != nil {
			t.Fatal(err)
		}
		f.onMetadataChangeEvent(&filer_pb.SubscribeMetadataResponse{
			Directory:         DirectoryEtcSeaweedFS,
			EventNotification: &filer_pb.EventNotification{OldEntry: conf, NewEntry: conf, NewParentPath: "/backup"},
		})
		if hasRule(f) {
			t.Error("the rule of the moved filer.conf still applies")
		}
	})
	t.Run("old delete of a file that is there again", func(t *testing.T) {
		f := start(t)
		f.onMetadataChangeEvent(&filer_pb.SubscribeMetadataResponse{
			Directory:         DirectoryEtcSeaweedFS,
			EventNotification: &filer_pb.EventNotification{OldEntry: conf},
		})
		if !hasRule(f) {
			t.Error("the rule of the present filer.conf is gone")
		}
	})
}

// changingStore calls onLookup once, after a lookup and before its answer.
type changingStore struct {
	*stubFilerStore
	onLookup func()
}

func (s *changingStore) FindEntry(ctx context.Context, p util.FullPath) (*Entry, error) {
	entry, err := s.stubFilerStore.FindEntry(ctx, p)
	if onLookup := s.onLookup; onLookup != nil {
		s.onLookup = nil
		onLookup()
	}
	return entry, err
}

// The rules of filer.conf are the ones it has after a change that comes while it is read.
func TestFilerConfChangedWhileItIsRead(t *testing.T) {
	ctx, path := context.Background(), util.NewFullPath(DirectoryEtcSeaweedFS, FilerConfName)
	store := &changingStore{stubFilerStore: newStubFilerStore()}
	f := newTestFiler(t, store.stubFilerStore, nil)
	f.Store = NewFilerStoreWrapper(store)
	write := func() {
		conf := &Entry{FullPath: path, Attr: Attr{Mode: 0644}, Content: []byte(`{"locations":[{"locationPrefix":"/data/","fsync":true}]}`)}
		if err := f.CreateEntry(ctx, conf, nil, false, false, nil, false, 0); err != nil {
			t.Error(err)
		}
	}

	store.onLookup = write
	f.LoadFilerConf()
	if !f.FilerConf.MatchStorageRule("/data/file").GetFsync() {
		t.Error("the rule of a new filer.conf is gone")
	}

	store.onLookup = func() {
		if err := f.Store.DeleteEntry(ctx, path); err != nil {
			t.Error(err)
		}
		f.LoadFilerConf() // as its event does
	}
	f.LoadFilerConf()
	if f.FilerConf.MatchStorageRule("/data/file").GetFsync() {
		t.Error("the rule of a deleted filer.conf is back")
	}
}

// The rules of filer.conf do not come back with chunks that were still being read
// when the file was deleted.
func TestFilerConfDeletedWhileItsChunksAreRead(t *testing.T) {
	content := []byte(`{"locations":[{"locationPrefix":"/data/","fsync":true}]}`)
	var f *Filer
	deleted := false
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if deleted {
			f.LoadFilerConf() // as the event of the delete does; the store has no filer.conf
		}
		_, _ = w.Write(content)
	}))
	t.Cleanup(volume.Close)
	f, _ = newFilerWithMaster(t, &lookupOnlyMaster{volumeUrl: strings.TrimPrefix(volume.URL, "http://")})
	size := uint64(len(content))
	conf := &filer_pb.Entry{
		Name:       FilerConfName,
		Attributes: &filer_pb.FuseAttributes{FileSize: size},
		Chunks:     []*filer_pb.FileChunk{{FileId: "1,0123456789", Size: size}},
	}

	f.reloadFilerConfiguration(conf)
	if !f.FilerConf.MatchStorageRule("/data/file").GetFsync() {
		t.Fatal("no rule after filer.conf was written")
	}
	deleted = true
	f.reloadFilerConfiguration(conf)
	if f.FilerConf.MatchStorageRule("/data/file").GetFsync() {
		t.Error("the rule of a deleted filer.conf is back")
	}
}
