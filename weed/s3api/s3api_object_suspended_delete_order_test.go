package s3api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// suspendedDeleteDone and suspendedPutDone bring the entries of b/k to what a
// whole DELETE or PUT leaves in a suspended bucket.
func suspendedDeleteDone(entries map[string]*filer_pb.Entry, commitTsNs int64) {
	delete(entries, "/buckets/b/k")
	entries["/buckets/b/k.versions/v_null"] = &filer_pb.Entry{Name: "v_null", Attributes: &filer_pb.FuseAttributes{},
		Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null"), s3_constants.ExtDeleteMarkerKey: []byte("true")}}
	entries["/buckets/b/k.versions"].CommitTsNs = commitTsNs
	entries["/buckets/b/k.versions"].Extended = map[string][]byte{
		s3_constants.ExtLatestVersionIdKey:          []byte("null"),
		s3_constants.ExtLatestVersionFileNameKey:    []byte("v_null"),
		s3_constants.ExtLatestVersionIsDeleteMarker: []byte("true"),
	}
}

func suspendedPutDone(entries map[string]*filer_pb.Entry, commitTsNs int64) {
	entries["/buckets/b/k"] = &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{FileSize: 2},
		Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null"), s3_constants.ExtETagKey: []byte("new")}}
	delete(entries, "/buckets/b/k.versions/v_null")
	entries["/buckets/b/k.versions"].CommitTsNs = commitTsNs
	entries["/buckets/b/k.versions"].Extended = map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")}
}

// requireNullOrDeleted reads b/k: the null version or its delete marker, never the
// version before them. It returns whether the key reads as deleted.
func requireNullOrDeleted(t *testing.T, s3a *S3ApiServer, step string) bool {
	t.Helper()
	latest, err := s3a.getLatestObjectVersion("b", "k")
	require.NoError(t, err, step)
	require.Contains(t, []string{"", "null"}, string(latest.Extended[s3_constants.ExtVersionIdKey]), "%s: the key reads as %s", step, latest.Name)
	return string(latest.Extended[s3_constants.ExtDeleteMarkerKey]) == "true"
}

func deleteSuspendedK(s3a *S3ApiServer) s3err.ErrorCode {
	_, code := s3a.deleteVersionedObject(httptest.NewRequest(http.MethodDelete, "/b/k", nil), "b", "k", "", s3_constants.VersioningSuspended, nil)
	return code
}

// However far the filer gets with a suspended delete, the key reads as the object
// or as deleted, and the delete sent again completes it.
func TestSuspendedDeleteStoppedBetweenItsSteps(t *testing.T) {
	for _, routed := range []bool{true, false} {
		for _, nested := range []bool{false, true} {
			t.Run(fmt.Sprintf("routed=%v/nested=%v", routed, nested), func(t *testing.T) {
				for stopAfter, steps := 0, 1; stopAfter <= steps; stopAfter++ {
					s3a, f, atDefault := suspendedDeleteServer(t)
					if !routed {
						s3a.objectWriteLockClient, f = nil, atDefault
					}
					if nested {
						f.entries["/buckets/b/k"].IsDirectory = true
						f.entries["/buckets/b/k"].MarkPrefixObject()
						f.entries["/buckets/b/k/c"] = &filer_pb.Entry{Name: "c", Attributes: &filer_pb.FuseAttributes{FileSize: 1}}
					}
					f.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
						if f.txnCount == 1 {
							steps = len(req.Mutations)
							req.Mutations = req.Mutations[:min(stopAfter, steps)]
						} else {
							req.Mutations = nil
						}
					}
					deleteSuspendedK(s3a)
					f.txnCheck = nil
					deleted := requireNullOrDeleted(t, s3a, fmt.Sprintf("after %d of %d steps", stopAfter, steps))
					require.Equal(t, stopAfter >= steps-1, deleted, "after %d of %d steps", stopAfter, steps)

					require.Equal(t, s3err.ErrNone, deleteSuspendedK(s3a))
					require.True(t, requireNullOrDeleted(t, s3a, "after the delete"))
					require.False(t, isNullVersionObject(f.entries["/buckets/b/k"], "k"))
					require.Equal(t, nested, f.entries["/buckets/b/k/c"] != nil)
				}
			})
		}
	}
}

// An object that was written below other keys goes with its delete marker in one
// commit: the cleanup after the object's write, late, finds the delete done. The
// directory goes when nothing else is below it.
func TestSuspendedDeleteOfAnObjectStoredOnADirectory(t *testing.T) {
	for _, nested := range []bool{true, false} {
		t.Run(fmt.Sprintf("nested=%v", nested), func(t *testing.T) {
			s3a, f, _ := suspendedDeleteServer(t)
			f.entries["/buckets/b/k"].IsDirectory = true
			f.entries["/buckets/b/k"].MarkPrefixObject()
			f.entries["/buckets/b/k"].Extended[s3_constants.ExtETagKey] = []byte("written")
			if nested {
				f.entries["/buckets/b/k/c"] = &filer_pb.Entry{Name: "c", Attributes: &filer_pb.FuseAttributes{FileSize: 1}}
			}
			f.afterTxn = func(*filer_pb.ObjectTransactionRequest) {
				f.afterTxn = nil
				require.NoError(t, s3a.finalizeSuspendedNullWrite(context.Background(), s3a.objectWriteOwner("b", "k"), "b", "k", s3_constants.ExtETagKey, "written"))
			}
			require.Equal(t, s3err.ErrNone, deleteSuspendedK(s3a))
			require.True(t, requireNullOrDeleted(t, s3a, "after the delete"))
			require.Equal(t, nested, f.entries["/buckets/b/k"] != nil)
		})
	}
}

// A filer without transactions takes the steps one by one, in the same order.
func TestSuspendedDeleteStepsWithoutTransactions(t *testing.T) {
	s3a, _, f := suspendedDeleteServer(t)
	s3a.objectWriteLockClient = nil
	f.txnNoApply, f.txnErr = true, status.Error(codes.Unimplemented, "unknown method")
	var states []map[string]*filer_pb.Entry
	snapshot := func() {
		state := map[string]*filer_pb.Entry{}
		for path, entry := range f.entries {
			state[path] = proto.Clone(entry).(*filer_pb.Entry)
		}
		states = append(states, state)
	}
	f.beforeCreate, f.beforeUpdate, f.beforeDelete = snapshot, snapshot, snapshot
	require.Equal(t, s3err.ErrNone, deleteSuspendedK(s3a))
	f.beforeCreate, f.beforeUpdate, f.beforeDelete = nil, nil, nil
	require.Len(t, states, 3)
	require.NotContains(t, f.entries, "/buckets/b/k")
	require.True(t, requireNullOrDeleted(t, s3a, "after the delete"))

	for i, state := range states {
		f.entries = state
		requireNullOrDeleted(t, s3a, fmt.Sprintf("before write %d", i+1))
	}
}

// A PUT that lands after the marker of a delete in steps is not deleted with the
// null version the delete is about.
func TestSuspendedDeleteStepsKeepALaterPut(t *testing.T) {
	s3a, _, f := suspendedDeleteServer(t)
	s3a.objectWriteLockClient = nil
	f.txnNoApply, f.txnErr = true, status.Error(codes.Unimplemented, "unknown method")
	f.beforeLookup = func(key string) {
		if key == "/buckets/b/k" && string(f.entries["/buckets/b/k.versions"].Extended[s3_constants.ExtLatestVersionIdKey]) == "null" {
			suspendedPutDone(f.entries, 2)
		}
	}
	require.Equal(t, s3err.ErrNone, deleteSuspendedK(s3a))
	f.beforeLookup = nil
	require.False(t, requireNullOrDeleted(t, s3a, "after the PUT"))
}

// Nor is one that lands just before the null version goes, in the same second.
func TestSuspendedDeleteStepsKeepAPutJustBefore(t *testing.T) {
	s3a, _, f := suspendedDeleteServer(t)
	s3a.objectWriteLockClient = nil
	f.txnNoApply, f.txnErr = true, status.Error(codes.Unimplemented, "unknown method")
	f.entries["/buckets/b/k"].Attributes.Mtime, f.entries["/buckets/b/k"].Attributes.MtimeNs = 100, 5
	f.beforeDelete = func() {
		suspendedPutDone(f.entries, 2)
		f.entries["/buckets/b/k"].Attributes.Mtime, f.entries["/buckets/b/k"].Attributes.MtimeNs = 100, 6
	}
	require.Equal(t, s3err.ErrNone, deleteSuspendedK(s3a))
	f.beforeDelete = nil
	require.False(t, requireNullOrDeleted(t, s3a, "after the PUT"))
	require.Contains(t, f.entries, "/buckets/b/k")
}

// A read that began before another write of the key answers with what is there
// before or after it, not with the version that the null version displaced.
func TestReadOfASuspendedKeyBetweenItsWrites(t *testing.T) {
	type write struct {
		at   string // the lookup it lands before
		done func(entries map[string]*filer_pb.Entry, commitTsNs int64)
	}
	for _, tc := range []struct {
		name        string
		deleted     bool // at the start
		writes      []write
		wantDeleted bool
	}{
		{name: "deleted meanwhile", writes: []write{{"/buckets/b/k", suspendedDeleteDone}}, wantDeleted: true},
		{name: "deleted and written again meanwhile", writes: []write{{"/buckets/b/k", suspendedDeleteDone}, {"/buckets/b/k.versions", suspendedPutDone}}},
		{name: "written over the marker meanwhile", deleted: true, writes: []write{{"/buckets/b/k.versions/v_null", suspendedPutDone}}},
	} {
		for _, routed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/routed=%v", tc.name, routed), func(t *testing.T) {
				s3a, f, atDefault := suspendedDeleteServer(t)
				if !routed {
					s3a.objectWriteLockClient, f = nil, atDefault
				}
				f.entries["/buckets/b/k.versions"].CommitTsNs = 1
				if tc.deleted {
					suspendedDeleteDone(f.entries, 1)
				}
				lookups, landed := 0, 0
				f.beforeLookup = func(key string) {
					// The first lookup is the one of .versions that starts the read.
					if lookups++; lookups > 1 && landed < len(tc.writes) && key == tc.writes[landed].at {
						landed++
						tc.writes[landed-1].done(f.entries, int64(1+landed))
					}
				}
				require.Equal(t, tc.wantDeleted, requireNullOrDeleted(t, s3a, "the read"))
				require.Len(t, tc.writes, landed)
			})
		}
	}
}

// A listing that read the key's .versions entry before a delete does not list the
// version before the null version.
func TestListedEntryOfAKeyDeletedMeanwhile(t *testing.T) {
	s3a, atOwner, _ := suspendedDeleteServer(t)
	listed := proto.Clone(atOwner.entries["/buckets/b/k.versions"]).(*filer_pb.Entry)
	suspendedDeleteDone(atOwner.entries, 2)
	entry, err := s3a.getLatestVersionEntryFromDirectoryEntry("b", "k", listed, true)
	require.ErrorIs(t, err, ErrDeleteMarker, "listed %v", entry)
}

// The cleanup after a write of the null version leaves the marker of a delete that
// came in between.
func TestSuspendedNullWriteCleanupKeepsALaterDelete(t *testing.T) {
	for _, transactions := range []bool{true, false} {
		t.Run(fmt.Sprintf("transactions=%v", transactions), func(t *testing.T) {
			s3a, _, f := suspendedDeleteServer(t)
			s3a.objectWriteLockClient = nil
			if !transactions {
				f.txnNoApply, f.txnErr = true, status.Error(codes.Unimplemented, "unknown method")
			}
			suspendedDeleteDone(f.entries, 1)
			written := &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{FileSize: 2},
				Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null"), s3_constants.ExtETagKey: []byte("new")}}
			f.entries["/buckets/b/k"] = written

			if transactions {
				f.beforeLookup = func(key string) {
					if key != "/buckets/b/k" {
						suspendedDeleteDone(f.entries, 2)
					}
				}
			}
			require.NoError(t, s3a.finalizeSuspendedNullWrite(context.Background(), "", "b", "k", s3_constants.ExtETagKey, "new"))
			f.beforeLookup = nil
			require.Equal(t, transactions, requireNullOrDeleted(t, s3a, "after the cleanup"))
		})
	}
}

// A latest version that moves at every look fails the read.
func TestReadOfAKeyThatKeepsChanging(t *testing.T) {
	s3a, atOwner, _ := suspendedDeleteServer(t)
	delete(atOwner.entries, "/buckets/b/k")
	atOwner.beforeLookup = func(string) { atOwner.entries["/buckets/b/k.versions"].CommitTsNs++ }
	entry, err := s3a.getLatestObjectVersion("b", "k")
	require.Error(t, err, "read %v", entry)
	require.False(t, errors.Is(err, filer_pb.ErrNotFound))
}
