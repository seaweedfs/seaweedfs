package weed_server

import (
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	versionedObject  = "/buckets/bucket/k/obj"
	versionsOfObject = versionedObject + s3_constants.VersionsFolder
)

// versionNames are of one object, from the oldest to the newest version. Their ids are
// inverted, so the newest one is listed first.
var versionNames = []string{"v_67090f5ff9c329c1007fe8ee616db2b7", "v_67090f5fcaf00cdcaad5679b2e24f1ae", "v_67090f5ed357301dc51d0bb31ff357a2"}

// versionPut is what a gateway sends for a PutObject in a versioned bucket.
func versionPut(name string) *filer_pb.ObjectTransactionRequest {
	return &filer_pb.ObjectTransactionRequest{
		LockKey: versionedObject,
		Mutations: []*filer_pb.ObjectMutation{{
			Type: filer_pb.ObjectMutation_PUT, Directory: versionsOfObject, Entry: &filer_pb.Entry{
				Name:       name,
				Attributes: &filer_pb.FuseAttributes{Mtime: 1700000000, Crtime: 1700000000, FileMode: 0660, FileSize: 4},
				Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte(strings.TrimPrefix(name, "v_"))},
			},
		}, {
			Type: filer_pb.ObjectMutation_RECOMPUTE_LATEST, Directory: "/buckets/bucket/k", Name: "obj" + s3_constants.VersionsFolder, Recompute: &filer_pb.Recompute{
				ScanDir:      versionsOfObject,
				NameToKey:    s3_constants.ExtLatestVersionFileNameKey,
				CopyExtended: map[string]string{s3_constants.ExtLatestVersionIdKey: s3_constants.ExtVersionIdKey},
				DemoteKey:    s3_constants.ExtNoncurrentSinceNsKey,
				DemoteValue:  []byte("777"),
			},
		}},
	}
}

// ifVersionsAre has req stored only if the directory of the versions is still as its gateway
// has read it, nil for none.
func ifVersionsAre(req *filer_pb.ObjectTransactionRequest, read *filer_pb.Entry) *filer_pb.ObjectTransactionRequest {
	req.Mutations[0].ConditionKey = versionsOfObject
	req.Mutations[0].Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: read}}}
	return req
}

// twoFilersOfABucket are two filers on one store with the bucket b.
func twoFilersOfABucket(t *testing.T) (a, b *FilerServer, store *versionedTxnStore, queue *captureQueue) {
	a, b, store, queue = twoFilersOnOneStore(t)
	a.filer.DirBucketsPath, b.filer.DirBucketsPath = "/buckets", "/buckets"
	store.entries["/buckets"], store.entries["/buckets/bucket"] = newDirectoryEntry("/buckets", 1), newDirectoryEntry("/buckets/bucket", 2)
	return a, b, store, queue
}

func mustStoreVersion(t *testing.T, server *FilerServer, name string) {
	t.Helper()
	if resp, err := server.ObjectTransaction(t.Context(), versionPut(name)); err != nil || resp.Error != "" || resp.LogTsNs == 0 {
		t.Errorf("store %s: %v, %v", name, resp, err)
	}
}

func checkLatest(t *testing.T, store *versionedTxnStore, want string) {
	t.Helper()
	if latest := storedEntry(t, store, versionsOfObject).Extended[s3_constants.ExtLatestVersionFileNameKey]; string(latest) != want {
		t.Errorf("the latest version is %s, want %s", latest, want)
	}
}

func checkDemoted(t *testing.T, store *versionedTxnStore, name, want string) {
	t.Helper()
	if since := storedEntry(t, store, versionsOfObject+"/"+name).Extended[s3_constants.ExtNoncurrentSinceNsKey]; string(since) != want {
		t.Errorf("%s is noncurrent since %q, want %q", name, since, want)
	}
}

func checkNotLocked(t *testing.T, server *FilerServer, path string) {
	t.Helper()
	if unlock, acquired := server.tryLockEntry("test", util.FullPath(path)); !acquired {
		t.Errorf("%s is still locked", path)
	} else {
		unlock()
	}
}

// The version, the directory that names it and the version that it replaces go into the store
// with one commit, and are announced after it in the order they were always in.
func TestAVersionIsStoredWithOneCommit(t *testing.T) {
	a, _, store, queue := twoFilersOfABucket(t)
	for i, name := range versionNames[:2] {
		mustStoreVersion(t, a, name)
		if n := store.commitCount(); n != i+1 {
			t.Errorf("%d commits for %d versions", n, i+1)
		}
		checkLatest(t, store, name)
		checkDemoted(t, store, name, "")
	}
	checkDemoted(t, store, versionNames[0], "777")
	first, second := versionsOfObject+"/"+versionNames[0], versionsOfObject+"/"+versionNames[1]
	checkNotLocked(t, a, first)
	checkEvents(t, queue, "/buckets/bucket/k", versionsOfObject, first, versionsOfObject, second, versionsOfObject, first)
	checkNoStampInFlight(t, a)
	latest := func(entry *filer_pb.Entry) string {
		return string(entry.GetExtended()[s3_constants.ExtLatestVersionFileNameKey])
	}
	moved := queue.snapshot()[5].notification
	if latest(moved.OldEntry) != versionNames[0] || latest(moved.NewEntry) != versionNames[1] {
		t.Errorf("the event says that the latest version was %s and is %s", latest(moved.OldEntry), latest(moved.NewEntry))
	}
}

// What is not committed leaves nothing in the store, no event, and nothing locked.
func TestAVersionThatIsNotCommittedLeavesNothing(t *testing.T) {
	for _, tc := range []struct {
		name     string
		refusal  error
		recorded bool // a commit without an answer may have been made, so it is not run again
	}{
		{"no answer", errors.New("no answer"), true},
		{"another writer each time", fmt.Errorf("%w: each time", filer.ErrTransactionConflict), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, store, queue := twoFilersOfABucket(t)
			mustStoreVersion(t, a, versionNames[0])
			before, events := maps.Clone(store.entries), len(queue.snapshot())
			store.refuse = func(int) error { return tc.refusal }
			req := versionPut(versionNames[1])
			req.RequestId = "one"
			resp, err := a.ObjectTransaction(t.Context(), proto.Clone(req).(*filer_pb.ObjectTransactionRequest))
			if failed := err != nil || resp.Error != ""; !failed || (err == nil) != tc.recorded {
				t.Errorf("answered with %v, %v", resp, err)
			}
			if !maps.Equal(store.entries, before) {
				t.Errorf("the store has changed")
			}
			if n := len(queue.snapshot()); n != events {
				t.Errorf("%d events", n-events)
			}
			checkNoStampInFlight(t, a)
			checkNotLocked(t, a, versionsOfObject+"/"+versionNames[0])

			store.refuse = nil
			resp, err = a.ObjectTransaction(t.Context(), req)
			if stored := err == nil && resp.Error == ""; stored == tc.recorded {
				t.Errorf("the same request again was answered with %v, %v", resp, err)
			}
		})
	}
}

// The lock of the object is per filer. When two store a version at the same time, as their
// lists of filers differ, the newest one is the latest, and the other one is not taken for it.
func TestVersionsStoredThroughTwoFilers(t *testing.T) {
	for _, guarded := range []bool{false, true} {
		t.Run(fmt.Sprintf("guarded=%v", guarded), func(t *testing.T) {
			a, b, store, _ := twoFilersOfABucket(t)
			mustStoreVersion(t, a, versionNames[0])
			req := versionPut(versionNames[1])
			if guarded {
				ifVersionsAre(req, storedEntry(t, store, versionsOfObject).ToProtoEntry())
			}
			var stored atomic.Bool
			store.afterList = func(dir util.FullPath) { // also for the other filer
				if dir == versionsOfObject && stored.CompareAndSwap(false, true) {
					mustStoreVersion(t, b, versionNames[2])
				}
			}
			resp, err := a.ObjectTransaction(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			if store.conflicts.Load() == 0 {
				t.Error("no commit was refused")
			}
			checkLatest(t, store, versionNames[2])
			checkNoStampInFlight(t, a, b)
			if guarded {
				if resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED || resp.FailedMutation == nil || *resp.FailedMutation != 0 {
					t.Errorf("answered with %v, want that the first mutation is refused", resp)
				}
				if _, found := store.entries[versionsOfObject+"/"+versionNames[1]]; found {
					t.Error("the refused version is stored")
				}
			} else if resp.Error != "" {
				t.Errorf("answered with %v", resp)
			}
		})
	}
}

// A version that is just written is marked as noncurrent after that, and the new one does not
// wait for it.
func TestAVersionDoesNotWaitForTheOneItReplaces(t *testing.T) {
	a, _, store, queue := twoFilersOfABucket(t)
	mustStoreVersion(t, a, versionNames[0])
	earlier := util.FullPath(versionsOfObject + "/" + versionNames[0])
	lock := a.entryLockTable.AcquireLock("test", earlier, util.ExclusiveLock)
	done := make(chan struct{})
	go func() {
		defer close(done)
		mustStoreVersion(t, a, versionNames[1])
	}()
	for deadline := time.Now().Add(10 * time.Second); store.commitCount() < 2; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the new version waits")
		}
	}
	checkDemoted(t, store, versionNames[0], "")
	a.entryLockTable.ReleaseLock(earlier, lock)
	<-done
	checkLatest(t, store, versionNames[1])
	checkDemoted(t, store, versionNames[0], "777")
	checkNoStampInFlight(t, a)
	if n := len(queue.snapshot()); n != 7 {
		t.Errorf("%d events, want 7", n)
	}
}

// A version is stored once more when the answer to the first time was lost.
func TestAVersionThatIsThereIsReplaced(t *testing.T) {
	a, _, store, queue := twoFilersOfABucket(t)
	mustStoreVersion(t, a, versionNames[0])
	req := versionPut(versionNames[0])
	req.Mutations[0].Entry.Attributes.FileSize = 5
	if resp, err := a.ObjectTransaction(t.Context(), req); err != nil || resp.Error != "" {
		t.Fatalf("answered with %v, %v", resp, err)
	}
	version := versionsOfObject + "/" + versionNames[0]
	if size := storedEntry(t, store, version).FileSize; size != 5 {
		t.Errorf("the stored version has %d bytes, want 5", size)
	}
	checkLatest(t, store, versionNames[0])
	checkDemoted(t, store, versionNames[0], "")
	checkNoStampInFlight(t, a)
	for _, event := range queue.snapshot()[4:] {
		if event.key == version && event.notification.OldEntry == nil {
			t.Error("the event does not say that the version was there")
		}
	}
}

// Another filer removes the folder of the object as an empty one before the version shows.
func TestAVersionKeepsItsFolder(t *testing.T) {
	a, _, store, _ := twoFilersOfABucket(t)
	folder := util.FullPath("/buckets/bucket/k")
	store.entries[string(folder)] = newDirectoryEntry(string(folder), 3)
	meanwhile(store, folder, 1, func() {
		if err := store.DeleteEntry(t.Context(), folder); err != nil {
			t.Error(err)
		}
	})
	mustStoreVersion(t, a, versionNames[0])
	storedEntry(t, store, string(folder))
	checkNoStampInFlight(t, a)
}

func TestAVersionIsNotStoredInADeletedBucket(t *testing.T) {
	a, _, store, queue := twoFilersOfABucket(t)
	delete(store.entries, "/buckets/bucket")
	before := maps.Clone(store.entries)
	resp, err := a.ObjectTransaction(metadata.NewIncomingContext(t.Context(), metadata.Pairs(filer_pb.RequireBucketKey, "true")), versionPut(versionNames[0]))
	if err != nil || resp.ErrorCode != filer_pb.FilerError_BUCKET_DELETED {
		t.Errorf("answered with %v, %v", resp, err)
	}
	if !maps.Equal(store.entries, before) || len(queue.snapshot()) != 0 {
		t.Error("something is stored or announced")
	}
	checkNoStampInFlight(t, a)
}

// The latest one of versions with ids of the old format is the last in a list of all.
func TestAVersionWithAnOldIdIsStoredStepByStep(t *testing.T) {
	a, _, store, _ := twoFilersOfABucket(t)
	for i, id := range []string{"18a1b2c3d4e5f60700112233445566aa", "18a1b2c3d4e5f60800112233445566aa"} {
		req := versionPut("v_" + id)
		req.Mutations[1].Recompute.Descending, req.Mutations[1].Recompute.ExcludeName = true, "v_null"
		if resp, err := a.ObjectTransaction(t.Context(), req); err != nil || resp.Error != "" {
			t.Errorf("version %d: %v, %v", i, resp, err)
		}
		checkLatest(t, store, "v_"+id)
	}
	checkDemoted(t, store, "v_18a1b2c3d4e5f60700112233445566aa", "777")
	if n := store.commitCount(); n != 0 {
		t.Errorf("%d transactions", n)
	}
}

// The answers are those of a store without such transactions, which has the mutations one
// after the other.
func TestAVersionIsRefusedAsBefore(t *testing.T) {
	exists := func(kind filer_pb.WriteCondition_Kind) *filer_pb.WriteCondition {
		return &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: kind}}}
	}
	readOnly := func(server *FilerServer) {
		if err := server.filer.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/bucket/", ReadOnly: true}); err != nil {
			t.Error(err)
		}
	}
	for name, change := range map[string]func(server *FilerServer, req *filer_pb.ObjectTransactionRequest){
		"no condition": func(*FilerServer, *filer_pb.ObjectTransactionRequest) {},
		"if none match, and there is a version": func(_ *FilerServer, req *filer_pb.ObjectTransactionRequest) {
			req.Condition, req.ConditionAltKey, req.ConditionPreferAlt = exists(filer_pb.WriteCondition_IF_NOT_EXISTS), versionsOfObject, true
		},
		"if match, and there is a version": func(_ *FilerServer, req *filer_pb.ObjectTransactionRequest) {
			req.Condition, req.ConditionAltKey, req.ConditionPreferAlt = exists(filer_pb.WriteCondition_IF_EXISTS), versionsOfObject, true
		},
		"if match without the versions": func(_ *FilerServer, req *filer_pb.ObjectTransactionRequest) {
			req.Condition = exists(filer_pb.WriteCondition_IF_EXISTS)
		},
		"the condition is on a version": func(_ *FilerServer, req *filer_pb.ObjectTransactionRequest) {
			req.Condition, req.ConditionKey = exists(filer_pb.WriteCondition_IF_EXISTS), versionsOfObject+"/"+versionNames[0]
		},
		"the versions have changed": func(_ *FilerServer, req *filer_pb.ObjectTransactionRequest) { ifVersionsAre(req, nil) },
		"the put has its own condition": func(_ *FilerServer, req *filer_pb.ObjectTransactionRequest) {
			req.Mutations[0].Condition = exists(filer_pb.WriteCondition_IF_NOT_EXISTS)
		},
		"a name that is too long": func(_ *FilerServer, req *filer_pb.ObjectTransactionRequest) {
			req.Mutations[0].Entry.Name = "v_" + strings.Repeat("0", 300)
		},
		"an invalid path": func(_ *FilerServer, req *filer_pb.ObjectTransactionRequest) {
			req.Mutations[0].Directory = "/buckets/.b/k/obj.versions/../x"
			req.Mutations[1].Recompute.ScanDir = req.Mutations[0].Directory
		},
		"a read-only path": func(server *FilerServer, _ *filer_pb.ObjectTransactionRequest) { readOnly(server) },
		"a read-only path, and the versions have changed": func(server *FilerServer, req *filer_pb.ObjectTransactionRequest) {
			readOnly(server)
			ifVersionsAre(req, nil)
		},
	} {
		answers := map[bool]string{}
		for _, atOnce := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, at once: %v", name, atOnce), func(t *testing.T) {
				a, _, store, queue := twoFilersOfABucket(t)
				mustStoreVersion(t, a, versionNames[0])
				if !atOnce {
					a.filer.Store = filer.NewFilerStoreWrapper(store.renameTestStore)
				}
				req := versionPut(versionNames[1])
				change(a, req)
				resp, err := a.ObjectTransaction(t.Context(), req)
				checkNoStampInFlight(t, a)
				if resp != nil {
					resp.LogTsNs = 0
				}
				latest := storedEntry(t, store, versionsOfObject).Extended[s3_constants.ExtLatestVersionFileNameKey]
				answers[atOnce] = fmt.Sprintf("%v, %v, %d events, latest %s", resp, err, len(queue.snapshot()), latest)
				t.Log(answers[atOnce])
			})
		}
		if answers[false] != answers[true] {
			t.Errorf("%s: one after the other: %s\nat once: %s", name, answers[false], answers[true])
		}
	}
}
