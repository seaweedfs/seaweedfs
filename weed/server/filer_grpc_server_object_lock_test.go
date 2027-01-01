package weed_server

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func underLegalHold(entry *filer.Entry, extended ...string) *filer.Entry {
	entry.Extended = map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)}
	for i := 0; i < len(extended); i += 2 {
		entry.Extended[extended[i]] = []byte(extended[i+1])
	}
	return entry
}

func deleteRefusingLocked(server *FilerServer, p util.FullPath) error {
	dir, name := p.DirAndName()
	_, err := filer_pb.DoRemoveRequest(context.Background(), directFilerClient{server: server}, &filer_pb.DeleteEntryRequest{
		Directory: dir, Name: name, IsRecursive: true, IgnoreRecursiveError: true, RefuseObjectLocked: true,
	})
	return err
}

func renameRefusingLocked(server *FilerServer, from, to util.FullPath) error {
	oldDir, oldName := from.DirAndName()
	newDir, newName := to.DirAndName()
	_, err := server.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName, RefuseObjectLocked: true,
	})
	return err
}

// directFilerClient calls DeleteEntry on the server without a connection.
type directFilerClient struct {
	filer_pb.SeaweedFilerClient
	server *FilerServer
}

func (c directFilerClient) DeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest, _ ...grpc.CallOption) (*filer_pb.DeleteEntryResponse, error) {
	return c.server.DeleteEntry(ctx, req)
}

func TestRefuseObjectLocked(t *testing.T) {
	for _, tt := range []struct {
		name    string
		path    util.FullPath
		entry   *filer.Entry
		refused bool
	}{
		{"locked file", "/D/sub/f", underLegalHold(newFileEntry("/D/sub/f", 104)), true},
		{"locked file below", "/D", underLegalHold(newFileEntry("/D/sub/f", 104)), true},
		{"locked directory object below", "/D", underLegalHold(newDirectoryEntry("/D/sub/m", 104)), true},
		{"delete marker", "/D/sub/f", underLegalHold(newFileEntry("/D/sub/f", 104), s3_constants.ExtDeleteMarkerKey, "true"), false},
		{"multipart upload below", "/D", underLegalHold(newDirectoryEntry("/D/.uploads/u", 104), s3_constants.ExtMultipartObjectKey, "k"), false},
		{"unlocked file below", "/D", newFileEntry("/D/sub/f", 104), false},
	} {
		for op, call := range map[string]func(*FilerServer) error{
			"delete": func(server *FilerServer) error { return deleteRefusingLocked(server, tt.path) },
			"rename": func(server *FilerServer) error { return renameRefusingLocked(server, tt.path, "/moved") },
		} {
			t.Run(op+" "+tt.name, func(t *testing.T) {
				store := newRenameTestStore()
				for i, dir := range []string{"/D", "/D/.uploads", "/D/sub"} {
					store.entries[dir] = newDirectoryEntry(dir, uint64(100+i))
				}
				// listed before the locked entry, so a delete that had started would take it
				store.entries["/D/a"] = newFileEntry("/D/a", 103)
				store.entries[string(tt.entry.FullPath)] = tt.entry
				err := call(newRaceTestServer(t, store))
				if !tt.refused {
					if err != nil || raceTestHas(store, string(tt.path)) {
						t.Fatalf("got %v, want %s gone", err, tt.path)
					}
					return
				}
				if status.Code(err) != codes.FailedPrecondition {
					t.Fatalf("got %v, want FailedPrecondition", err)
				}
				if !raceTestHas(store, "/D/a") || !raceTestHas(store, string(tt.entry.FullPath)) || raceTestHas(store, "/moved") {
					t.Fatalf("the refused %s changed the store", op)
				}
			})
		}
	}
}

func TestRefuseObjectLockedRenameTarget(t *testing.T) {
	store := newRenameTestStore()
	store.entries["/src"] = newFileEntry("/src", 101)
	store.entries["/dst"] = underLegalHold(newFileEntry("/dst", 102))
	err := renameRefusingLocked(newRaceTestServer(t, store), "/src", "/dst")
	if status.Code(err) != codes.FailedPrecondition || !raceTestHas(store, "/src") {
		t.Fatalf("got %v, want FailedPrecondition and the source in place", err)
	}
}

// putVersion sends the transaction S3 stores a version of key with. It locks
// the key, which is a sibling of the directory the version goes into.
func putVersion(server *FilerServer, key util.FullPath) error {
	dir := key + s3_constants.VersionsFolder
	resp, err := server.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{
		LockKey:   string(key),
		RequestId: "put " + string(key),
		Mutations: []*filer_pb.ObjectMutation{{
			Type:      filer_pb.ObjectMutation_PUT,
			Directory: string(dir),
			Entry:     underLegalHold(newFileEntry(string(dir.Child("v_1")), 200)).ToProtoEntry(),
		}},
	})
	if err == nil && resp.GetError() != "" {
		err = errors.New(resp.GetError())
	}
	return err
}

func TestVersionPutWaitsForTheCheckOfItsDirectory(t *testing.T) {
	for op, call := range map[string]func(*FilerServer) error{
		"delete": func(server *FilerServer) error { return deleteRefusingLocked(server, "/D/k.versions") },
		"rename": func(server *FilerServer) error { return renameRefusingLocked(server, "/D/k.versions", "/moved") },
	} {
		t.Run(op, func(t *testing.T) {
			store := newRenameTestStore()
			for i, dir := range []string{"/D", "/D/k.versions", "/D/k.versions/~"} {
				store.entries[dir] = newDirectoryEntry(dir, uint64(100+i))
			}
			server := newRaceTestServer(t, store)

			var put racingCall
			var once sync.Once
			store.afterList = func(dir util.FullPath) {
				if dir == "/D/k.versions/~" {
					once.Do(func() { put.start(t, func() error { return putVersion(server, "/D/k") }) })
				}
			}
			if err := call(server); err != nil {
				t.Errorf("%s: %v", op, err)
			}
			put.finish(t)
			if put.landed {
				t.Errorf("the version was stored while the %s was checking its directory", op)
			}
			if !raceTestHas(store, "/D/k.versions/v_1") {
				t.Errorf("the locked version is gone from its key")
			}
		})
	}
}

func postExpecting(server *FilerServer, method, target string, body []byte, want int) error {
	recorder := httptest.NewRecorder()
	server.PostHandler(recorder, httptest.NewRequest(method, target, bytes.NewReader(body)), int64(len(body)))
	if recorder.Code != want {
		return &httpRefusal{recorder.Code, recorder.Body.String()}
	}
	return nil
}

// The data of a write goes with the collection of its bucket: one that waited
// for the bucket's delete must not be answered as stored.
func TestWriteThatWaitedForTheDeleteOfItsBucketFails(t *testing.T) {
	const bucket = "/test-buckets/b"
	for name, write := range map[string]func(*FilerServer) error{
		"transaction": func(server *FilerServer) error { return putVersion(server, bucket+"/k") },
		"create":      func(server *FilerServer) error { return createOf(server, bucket+"/k", false)() },
		"create, parent check skipped": func(server *FilerServer) error {
			return createOf(server, bucket+"/k", true)()
		},
		"upload": func(server *FilerServer) error {
			return postExpecting(server, http.MethodPut, bucket+"/k", []byte("data"), http.StatusCreated)
		},
		"append": func(server *FilerServer) error {
			return postExpecting(server, http.MethodPut, bucket+"/k?op=append&saveInside=true", []byte("data"), http.StatusCreated)
		},
		"mkdir": func(server *FilerServer) error {
			return postExpecting(server, http.MethodPost, bucket+"/dir/", nil, http.StatusCreated)
		},
		"copy": func(server *FilerServer) error {
			return postExpecting(server, http.MethodPost, bucket+"/k?cp.from=/src", nil, http.StatusNoContent)
		},
		"extract": func(server *FilerServer) error {
			return server.createExtractedEntry(context.Background(), newFileEntry(bucket+"/k", 200), &operation.StorageOption{})
		},
		"tus": func(server *FilerServer) error {
			return server.createEntryAtOwner(context.Background(), newFileEntry(bucket+"/k", 200), 0)
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := newRenameTestStore()
			store.entries["/test-buckets"] = newDirectoryEntry("/test-buckets", 100)
			store.entries[bucket] = newDirectoryEntry(bucket, 101)
			store.entries["/src"] = newFileEntry("/src", 102)
			store.entries[bucket].Extended = map[string][]byte{s3_constants.ExtObjectLockEnabledKey: []byte(s3_constants.ObjectLockEnabled)}
			server := newRaceTestServer(t, store)
			server.option = &FilerOption{MaxMB: 1, SaveToFilerLimit: 1 << 20} // uploads need no volume server
			// shared with another path, so the delete has no collection to drop
			if err := server.filer.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/other/", Collection: "test_b"}); err != nil {
				t.Fatal(err)
			}

			var racing racingCall
			var once sync.Once
			store.afterList = func(dir util.FullPath) {
				if dir == bucket {
					once.Do(func() { racing.start(t, func() error { return write(server) }) })
				}
			}
			if err := deleteRefusingLocked(server, bucket); err != nil {
				t.Errorf("delete: %v", err)
			}
			racing.wait(t)
			if racing.landed {
				t.Error("the write ran while its bucket was being deleted")
			}
			if racing.err == nil || raceTestHas(store, bucket) {
				t.Errorf("the write was answered with %v, want an error and no bucket", racing.err)
			}
			if refusal := (*httpRefusal)(nil); errors.As(racing.err, &refusal) && refusal.code != http.StatusNotFound {
				t.Errorf("the write was answered with %v, want 404", refusal)
			}
		})
	}
}

// A store that cannot tell whether the bucket is there decides nothing: the
// same request sent again runs, and does not get the recorded failure.
func TestTransactionRunsAgainAfterAFailedLookupOfItsBucket(t *testing.T) {
	const bucket = "/test-buckets/b"
	store := newRenameTestStore()
	store.entries["/test-buckets"] = newDirectoryEntry("/test-buckets", 100)
	store.entries[bucket] = newDirectoryEntry(bucket, 101)
	server := newRaceTestServer(t, store)

	unlock, _ := filer.LockEntryPaths(server.entryLockTable, "test", bucket)
	var put racingCall
	put.start(t, func() error { return putVersion(server, bucket+"/k") })
	store.findErr = errors.New("store unavailable")
	unlock()
	put.wait(t)
	if put.err == nil {
		t.Fatal("the write was answered as stored")
	}
	store.findErr = nil
	if err := putVersion(server, bucket+"/k"); err != nil {
		t.Fatalf("sent again: %v", err)
	}
	if !raceTestHas(store, bucket+"/k.versions/v_1") {
		t.Fatal("the version is not stored")
	}
}
