package s3api

import (
	"crypto/md5"
	"encoding/base64"
	"encoding/xml"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// markerM is the marker "m/", kept on the directory m.
func markerM() *filer_pb.Entry {
	return &filer_pb.Entry{Name: "m", IsDirectory: true,
		Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755), Mime: "application/x-directory"},
		Extended:   map[string][]byte{S3TAG_PREFIX + "owner": []byte("m")}}
}

// objectM is the object "m", which a write of it stores on that same directory
// entry.
func objectM() *filer_pb.Entry {
	entry := prefixObjectEntry()
	entry.Name = "m"
	return entry
}

func deleteInBucketB(s3a *S3ApiServer, object string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodDelete, "/b/"+object, nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": object})
	rr := httptest.NewRecorder()
	s3a.DeleteObjectHandler(rr, req)
	return rr
}

// The delete of "m/" checks the entry and then removes it. Completing a multipart
// upload of m on its owner stores the object on that same entry, without the
// object write lock the delete holds, and the removal took it with its data: an
// empty marker was deleted, a nested one demoted, which strips the object. The
// removal now commits only while the entry is still the marker; an object written
// meanwhile stays, and "m/" is gone as asked.
func TestDeleteDirectoryKeyKeepsAnObjectWrittenMeanwhile(t *testing.T) {
	for _, tt := range []struct {
		name   string
		nested bool
		landOn int // the filer write the PUT lands before
	}{
		{name: "marker alone", landOn: 1},
		{name: "marker with keys under it", nested: true, landOn: 1},
		{name: "while the marker is demoted", nested: true, landOn: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			child := &filer_pb.Entry{Name: "x", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 1}}
			filer.mu.Lock()
			filer.entries["/buckets/b/m"] = markerM()
			if tt.nested {
				filer.entries["/buckets/b/m/x"] = child
			}
			writes := 0
			land := func() {
				writes++
				if writes == tt.landOn {
					filer.entries["/buckets/b/m"] = objectM()
				}
			}
			filer.beforeDelete = land
			filer.txnCheck = func(*filer_pb.ObjectTransactionRequest) { land() }
			filer.mu.Unlock()

			rr := deleteInBucketB(s3a, "m/")

			require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())
			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.GreaterOrEqual(t, writes, tt.landOn, "the PUT did not land")
			require.Equal(t, objectM().String(), filer.entries["/buckets/b/m"].String(), "the object written meanwhile was removed")
			if tt.nested {
				require.Equal(t, child.String(), filer.entries["/buckets/b/m/x"].String())
			}
		})
	}
}

// Without a write in between, the marker goes as before: deleted when nothing is
// nested under it, demoted to a plain directory otherwise.
func TestDeleteDirectoryKeyStillRemovesTheMarker(t *testing.T) {
	for _, nested := range []bool{false, true} {
		t.Run(map[bool]string{false: "alone", true: "with keys under it"}[nested], func(t *testing.T) {
			s3a, filer, _ := newHeaderTestServer(t, "")
			filer.mu.Lock()
			filer.entries["/buckets/b/m"] = markerM()
			if nested {
				filer.entries["/buckets/b/m/x"] = &filer_pb.Entry{Name: "x", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 1}}
			}
			filer.mu.Unlock()

			rr := deleteInBucketB(s3a, "m/")

			require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())
			filer.mu.Lock()
			defer filer.mu.Unlock()
			stored, ok := filer.entries["/buckets/b/m"]
			if !nested {
				require.False(t, ok, "the marker was not deleted")
				return
			}
			require.True(t, ok)
			require.True(t, stored.IsDirectory)
			require.Empty(t, stored.GetAttributes().GetMime(), "the marker was not demoted")
			require.NotContains(t, stored.Extended, S3TAG_PREFIX+"owner")
			require.Contains(t, filer.entries, "/buckets/b/m/x")
		})
	}
}

// The demotion writes back the directory it read, with the marker's metadata
// cleared. What else is set on the directory meanwhile, such as an extended
// attribute or a mode a mount sets, stays: the demotion commits only on the
// entry it was derived from, and otherwise reads the entry again.
func TestDeleteDirectoryKeyKeepsWhatIsSetOnTheDirectoryMeanwhile(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/m"] = markerM()
	filer.entries["/buckets/b/m/x"] = &filer_pb.Entry{Name: "x", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 1}}
	txns := 0
	filer.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
		txns++
		if txns == 2 { // the demotion, once the delete was refused
			stored := filer.entries["/buckets/b/m"]
			stored.Extended["xattr-user.note"] = []byte("kept")
			stored.Attributes.FileMode = uint32(os.ModeDir | 0700)
		}
	}
	filer.mu.Unlock()

	rr := deleteInBucketB(s3a, "m/")

	require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())
	filer.mu.Lock()
	defer filer.mu.Unlock()
	stored := filer.entries["/buckets/b/m"]
	require.NotNil(t, stored)
	require.Empty(t, stored.GetAttributes().GetMime(), "the marker was not demoted")
	require.NotContains(t, stored.Extended, S3TAG_PREFIX+"owner")
	require.Equal(t, "kept", string(stored.Extended["xattr-user.note"]), "the attribute set meanwhile was dropped")
	require.Equal(t, uint32(os.ModeDir|0700), stored.GetAttributes().GetFileMode(), "the mode set meanwhile was reverted")
	require.Contains(t, filer.entries, "/buckets/b/m/x")
}

// A legal hold put on the marker after the delete read it fails the removal's
// guard. The delete reads the marker again and refuses it, as it refuses a
// marker that was held when the request came, rather than report it deleted.
func TestDeleteDirectoryKeyRefusesAHoldPutMeanwhile(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, s3_constants.VersioningEnabled)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled,
		ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled}})
	filer.mu.Lock()
	filer.entries["/buckets/b/m"] = markerM()
	filer.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
		filer.entries["/buckets/b/m"].Extended[s3_constants.ExtLegalHoldKey] = []byte(s3_constants.LegalHoldOn)
	}
	filer.mu.Unlock()

	rr := deleteInBucketB(s3a, "m/")

	require.Equal(t, http.StatusForbidden, rr.Code, rr.Body.String())
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Contains(t, filer.entries, "/buckets/b/m", "the held marker was deleted")
}

// When the removal's guard fails, the delete reads the entry again. An entry
// deleted by then leaves nothing to delete: the request answers 204, not the
// 500 of a delete that reached a filer without the entry.
func TestDeleteDirectoryKeyOfAnEntryDeletedMeanwhile(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/m"] = markerM()
	txns := 0
	filer.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
		txns++
		filer.entries["/buckets/b/m"] = objectM()
	}
	filer.beforeLookup = func(key string) {
		if txns == 1 && key == "/buckets/b/m" {
			delete(filer.entries, key)
		}
	}
	filer.mu.Unlock()

	rr := deleteInBucketB(s3a, "m/")

	require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, 1, txns)
	require.NotContains(t, filer.entries, "/buckets/b/m")
}

// A directory that changes before every demotion is read again a bounded
// number of times; the delete then fails and leaves the directory as it is.
func TestDeleteDirectoryKeyGivesUpOnADirectoryThatKeepsChanging(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/m"] = markerM()
	filer.entries["/buckets/b/m/x"] = &filer_pb.Entry{Name: "x", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 1}}
	txns := 0
	filer.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
		txns++
		if req.Mutations[0].Type == filer_pb.ObjectMutation_PUT {
			filer.entries["/buckets/b/m"].Extended["xattr-user.n"] = []byte{byte(txns)}
		}
	}
	filer.mu.Unlock()

	rr := deleteInBucketB(s3a, "m/")

	requireS3Error(t, rr, s3err.ErrInternalError)
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, 2*directoryMarkerRemoveAttempts, txns, "each attempt is a delete and a demotion")
	require.Equal(t, "application/x-directory", filer.entries["/buckets/b/m"].GetAttributes().GetMime(), "the marker was demoted")
}

// A transaction that fails in transit is sent again, under the same request id,
// so a filer that applied it before the reply was lost answers with that outcome.
func TestDeleteDirectoryKeyRetriesATransientFailure(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/m"] = markerM()
	var ids []string
	filer.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
		ids = append(ids, req.RequestId)
		first := len(ids) == 1
		filer.txnNoApply = first
		filer.txnErr = nil
		if first {
			filer.txnErr = status.Error(codes.Unavailable, "connection reset before the transaction reached the filer")
		}
	}
	filer.mu.Unlock()

	rr := deleteInBucketB(s3a, "m/")

	require.Equal(t, http.StatusNoContent, rr.Code, rr.Body.String())
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Len(t, ids, 2)
	require.Equal(t, ids[0], ids[1], "the transaction was sent again under another request id")
	require.NotContains(t, filer.entries, "/buckets/b/m")
}

// The delete reads the marker on one filer, and its transaction may commit on
// another: the owner a failover filer passes it on to. A filer without the marker
// deletes nothing there, and the request does not answer 204 for it.
func TestDeleteDirectoryKeyIsNotReportedDoneOnAFilerWithoutTheMarker(t *testing.T) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	filer.mu.Lock()
	filer.entries["/buckets/b/m"] = markerM()
	txns := 0
	filer.beforeLookup = func(key string) {
		if key == "/buckets/b/m" {
			filer.entries[key] = markerM() // the filer the delete reads holds the marker
		}
	}
	filer.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
		txns++
		delete(filer.entries, "/buckets/b/m") // the filer the transaction reaches does not
	}
	filer.mu.Unlock()

	rr := deleteInBucketB(s3a, "m/")

	requireS3Error(t, rr, s3err.ErrInternalError)
	filer.mu.Lock()
	defer filer.mu.Unlock()
	require.Equal(t, directoryMarkerRemoveAttempts, txns, "each attempt reads the marker again")
}

// newBusyKeyServer returns a server whose filer writes the key k once more before
// each transaction, up to writes times.
func newBusyKeyServer(t *testing.T, writes int) (*S3ApiServer, *ambiguousPutFiler) {
	s3a, filer, _ := newHeaderTestServer(t, "")
	object := func(n int) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "k", Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 1, Mtime: int64(n)}}
	}
	filer.mu.Lock()
	defer filer.mu.Unlock()
	filer.entries["/buckets/b/k"] = object(0)
	txns := 0
	filer.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
		if txns++; txns <= writes {
			filer.entries["/buckets/b/k"] = object(txns)
		}
	}
	return s3a, filer
}

// Other clients write the key all the time. Each time the delete commits, the
// object is no longer the one it had read. It goes on until it gets one, for as
// long as a client can be left waiting.
func TestDeleteObjectGoesOnWhileTheKeyIsWritten(t *testing.T) {
	timeout, budget := busyKeyDeleteTimeout, filerRetryRequestBudget
	t.Cleanup(func() { busyKeyDeleteTimeout, filerRetryRequestBudget = timeout, budget })
	// the pauses for a busy key are not taken from those for a failing filer
	filerRetryRequestBudget = 10 * time.Millisecond
	for _, tt := range []struct {
		name    string
		writes  int
		timeout time.Duration
		want    int
	}{
		{"for a while", 20, timeout, http.StatusNoContent},
		{"without end", math.MaxInt, 100 * time.Millisecond, http.StatusInternalServerError},
	} {
		t.Run(tt.name, func(t *testing.T) {
			busyKeyDeleteTimeout = tt.timeout
			s3a, filer := newBusyKeyServer(t, tt.writes)

			started := time.Now()
			rr := deleteInBucketB(s3a, "k")

			require.Equal(t, tt.want, rr.Code, rr.Body.String())
			require.Less(t, time.Since(started), 2*time.Second)
			filer.mu.Lock()
			defer filer.mu.Unlock()
			if tt.want == http.StatusNoContent {
				require.NotContains(t, filer.entries, "/buckets/b/k")
			}
		})
	}
}

// A request may name busy keys as often as it likes: it does not wait for each of
// them anew.
func TestDeleteObjectsWaitsOnceForBusyKeys(t *testing.T) {
	timeout := busyKeyDeleteTimeout
	t.Cleanup(func() { busyKeyDeleteTimeout = timeout })
	busyKeyDeleteTimeout = 100 * time.Millisecond
	s3a, _ := newBusyKeyServer(t, math.MaxInt)
	const deletes = 20
	body := "<Delete>" + strings.Repeat("<Object><Key>k</Key></Object>", deletes) + "</Delete>"
	r := httptest.NewRequest(http.MethodPost, "/b?delete", strings.NewReader(body))
	sum := md5.Sum([]byte(body))
	r.Header.Set("Content-Md5", base64.StdEncoding.EncodeToString(sum[:]))
	w := httptest.NewRecorder()

	started := time.Now()
	s3a.DeleteMultipleObjectsHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b"}))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var result DeleteObjectsResponse
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &result))
	require.Len(t, result.Errors, deletes)
	require.Less(t, time.Since(started), 2*time.Second)
}

// The key held what If-Match names and is then written with other content all the
// time: the delete is refused, and does not wait for the writes to stop.
func TestDeleteObjectIfMatchIsRefusedWhileTheKeyIsWritten(t *testing.T) {
	s3a, filer := newBusyKeyServer(t, 0)
	filer.mu.Lock()
	first := filer.entries["/buckets/b/k"]
	txns := 0
	filer.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
		txns++
		content := []byte(strconv.Itoa(txns))
		filer.entries["/buckets/b/k"] = &filer_pb.Entry{Name: "k", Content: content, Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: uint64(len(content)), Mtime: int64(txns)}}
	}
	filer.mu.Unlock()
	r := httptest.NewRequest(http.MethodDelete, "/b/k", nil)
	r.Header.Set("If-Match", s3a.getObjectETag(first))
	w := httptest.NewRecorder()

	started := time.Now()
	s3a.DeleteObjectHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "k"}))

	require.Equal(t, http.StatusPreconditionFailed, w.Code, w.Body.String())
	require.Less(t, time.Since(started), 2*time.Second)
}
