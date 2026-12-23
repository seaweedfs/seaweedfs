package filer

import (
	"context"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type bucketTrackingStore struct {
	created []string
	deleted []string
}

func (s *bucketTrackingStore) GetName() string { return "bucket-tracking" }
func (s *bucketTrackingStore) Initialize(configuration util.Configuration, prefix string) error {
	return nil
}
func (s *bucketTrackingStore) InsertEntry(context.Context, *Entry) error { return nil }
func (s *bucketTrackingStore) UpdateEntry(context.Context, *Entry) error { return nil }
func (s *bucketTrackingStore) FindEntry(context.Context, util.FullPath) (*Entry, error) {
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
	store := &bucketTrackingStore{}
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
