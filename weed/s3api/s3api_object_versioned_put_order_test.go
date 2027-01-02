package s3api

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

type noopObjectWriteLock struct{}

func (noopObjectWriteLock) StopShortLivedLock() error { return nil }

func newVersionedPutFiler(t *testing.T) (*ambiguousPutFiler, *S3ApiServer) {
	t.Helper()
	firstId := generateVersionId(true)
	firstName := "v_" + firstId
	filerImpl := &ambiguousPutFiler{
		volume: startFakeVolumeServer(t),
		entries: map[string]*filer_pb.Entry{
			"/buckets/b": {
				Name:        "b",
				IsDirectory: true,
				Attributes:  &filer_pb.FuseAttributes{},
				Extended:    map[string][]byte{s3_constants.ExtVersioningKey: []byte(s3_constants.VersioningEnabled)},
			},
			"/buckets/b/k.versions": {
				Name:        "k.versions",
				IsDirectory: true,
				Attributes:  &filer_pb.FuseAttributes{},
				Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey:       []byte(firstId),
					s3_constants.ExtLatestVersionFileNameKey: []byte(firstName),
				},
			},
			"/buckets/b/k.versions/" + firstName: {
				Name:       firstName,
				Attributes: &filer_pb.FuseAttributes{FileSize: 1},
				Extended: map[string][]byte{
					s3_constants.ExtETagKey:      []byte("abc123"),
					s3_constants.ExtVersionIdKey: []byte(firstId),
				},
			},
		},
		apply: true,
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	return filerImpl, s3a
}

func latestVersionId(f *ambiguousPutFiler) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return string(f.entries["/buckets/b/k.versions"].Extended[s3_constants.ExtLatestVersionIdKey])
}

// A conditional PUT that waits on the object write lock while a DELETE commits
// must still become the latest version once its condition passes.
func TestVersionedConditionalPutAfterLockWaitBecomesLatest(t *testing.T) {
	filerImpl, s3a := newVersionedPutFiler(t)
	var markerId string
	s3a.newObjectWriteLock = func(bucket, object string) (objectWriteLock, error) {
		if markerId == "" {
			var err error
			if markerId, _, err = s3a.createDeleteMarker(bucket, object); err != nil {
				t.Fatalf("create delete marker: %v", err)
			}
		}
		return noopObjectWriteLock{}, nil
	}

	r := httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("new"))
	r.Header.Set(s3_constants.IfNoneMatch, "*")
	versionId, _, code, _ := s3a.putVersionedObject(r, "b", "k", r.Body, "")
	if code != s3err.ErrNone {
		t.Fatalf("If-None-Match PUT after the key was deleted = %v, want success", code)
	}
	if markerId == "" || latestVersionId(filerImpl) == markerId {
		t.Fatalf("latest stayed on delete marker %q, want the accepted PUT", markerId)
	}
	if got := latestVersionId(filerImpl); got != versionId {
		t.Fatalf("latest version = %q, want the returned version %q", got, versionId)
	}
	if compareVersionIds(markerId, versionId) <= 0 {
		t.Fatalf("version %q does not order after delete marker %q", versionId, markerId)
	}
	filerImpl.mu.Lock()
	stored := filerImpl.entries["/buckets/b/k.versions/"+s3a.getVersionFileName(versionId)]
	filerImpl.mu.Unlock()
	if stored == nil || string(stored.Extended[s3_constants.ExtVersionIdKey]) != versionId {
		t.Fatalf("version file for %q missing or carries another id", versionId)
	}
}

// A routed PUT whose upload overlaps a DELETE commits after it, so the delete
// marker must not stay latest over the accepted write.
func TestVersionedRoutedPutAfterConcurrentDeleteBecomesLatest(t *testing.T) {
	filerImpl, s3a := newVersionedPutFiler(t)
	filerAddr := s3a.option.Filers[0]
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)

	markerId := ""
	filerImpl.beforeAssign = func() {
		if markerId != "" {
			return
		}
		markerId = generateVersionId(true)
		markerName := "v_" + markerId
		filerImpl.entries["/buckets/b/k.versions/"+markerName] = &filer_pb.Entry{
			Name:       markerName,
			Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{
				s3_constants.ExtVersionIdKey:    []byte(markerId),
				s3_constants.ExtDeleteMarkerKey: []byte("true"),
			},
		}
		pointer := filerImpl.entries["/buckets/b/k.versions"]
		pointer.Extended[s3_constants.ExtLatestVersionIdKey] = []byte(markerId)
		pointer.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte(markerName)
	}

	r := httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("new"))
	versionId, _, code, _ := s3a.putVersionedObject(r, "b", "k", r.Body, "")
	if code != s3err.ErrNone {
		t.Fatalf("PUT = %v", code)
	}
	if filerImpl.txnCount != 2 {
		t.Fatalf("the PUT took %d transactions, want 2: the marker refuses the first", filerImpl.txnCount)
	}
	if got := latestVersionId(filerImpl); got != versionId {
		t.Fatalf("latest version = %q, want the returned version %q (delete marker %q)", got, versionId, markerId)
	}
}

// Without another write in between, the entry that tells the format of the
// version id is also the one the commit is checked against.
func TestVersionedRoutedPutLooksUpTheVersionsOnce(t *testing.T) {
	for _, object := range []string{"k", "new"} {
		filerImpl, s3a := newVersionedPutFiler(t)
		routeToOwner(s3a)
		lookups := 0
		filerImpl.beforeLookup = func(key string) {
			if key == "/buckets/b/"+object+".versions" {
				lookups++
			}
		}
		r := httptest.NewRequest(http.MethodPut, "/b/"+object, strings.NewReader("new"))
		if _, _, code, _ := s3a.putVersionedObject(r, "b", object, r.Body, ""); code != s3err.ErrNone {
			t.Fatalf("PUT %s = %v", object, code)
		}
		if lookups != 1 || filerImpl.txnCount != 1 {
			t.Errorf("PUT %s took %d lookups and %d transactions, want one of each", object, lookups, filerImpl.txnCount)
		}
	}
}

// A suspended DELETE leaves v_null in the history. The first routed PUT
// after versioning is re-enabled must displace it without removing it.
func TestVersionedRoutedPutAfterNullDeleteMarker(t *testing.T) {
	const legacy = "17000000000000000000000000000001"
	const inverted = "68000000000000000000000000000002"
	for _, tc := range []struct {
		name     string
		history  []string
		inverted bool
	}{
		{"marker only", nil, true},
		{"inverted history", []string{inverted}, true},
		{"legacy history", []string{legacy}, false},
		{"mixed history", []string{legacy, inverted}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, s3a := newVersionedPutFiler(t)
			const dir = "/buckets/b/k.versions/"
			first := s3a.getVersionFileName(latestVersionId(f))
			if err := s3a.createNullDeleteMarker("b", "k"); err != nil {
				t.Fatal(err)
			}
			delete(f.entries, dir+first)
			for _, id := range tc.history {
				name := s3a.getVersionFileName(id)
				f.entries[dir+name] = &filer_pb.Entry{
					Name:       name,
					Attributes: &filer_pb.FuseAttributes{},
					Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)},
				}
			}
			if got := latestVersionId(f); got != "null" {
				t.Fatalf("latest before PUT = %q, want null", got)
			}
			routeToOwner(s3a)
			f.txnCount = 0 // the delete stamped the version before it
			r := httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("new"))
			id, _, code, _ := s3a.putVersionedObject(r, "b", "k", r.Body, "")
			if code != s3err.ErrNone || f.txnCount != 1 {
				t.Fatalf("PUT = %v, transactions = %d, want success via one transaction", code, f.txnCount)
			}
			if got := latestVersionId(f); got != id {
				t.Fatalf("latest after PUT = %q, want returned version %q", got, id)
			}
			if len(tc.history) < 2 && isNewFormatVersionId(id) != tc.inverted {
				t.Errorf("version %q: want inverted format = %t", id, tc.inverted)
			}
			head := httptest.NewRequest(http.MethodHead, "/b/k", nil)
			w := httptest.NewRecorder()
			s3a.HeadObjectHandler(w, mux.SetURLVars(head, map[string]string{"bucket": "b", "object": "k"}))
			if got := w.Header().Get("x-amz-version-id"); w.Code != http.StatusOK || got != id {
				t.Errorf("HEAD = %d, version %q, want 200 and %q", w.Code, got, id)
			}
			marker, err := s3a.nullDeleteMarkerEntry("b", "k")
			if err != nil || marker == nil {
				t.Fatalf("null delete marker missing from history: %v", err)
			}
			if len(marker.Extended[s3_constants.ExtNoncurrentSinceNsKey]) == 0 {
				t.Error("displaced null marker missing noncurrent timestamp")
			}
		})
	}
}

func TestVersionedRoutedPutAfterSuspendedNullWrite(t *testing.T) {
	f, s3a := newVersionedPutFiler(t)
	const dir = "/buckets/b/k.versions"
	first := dir + "/" + s3a.getVersionFileName(latestVersionId(f))
	entry := f.entries[first]
	delete(f.entries, first)
	legacy := createOldFormatVersionId(1700000000000000000)
	entry.Name = s3a.getVersionFileName(legacy)
	entry.Extended[s3_constants.ExtVersionIdKey] = []byte(legacy)
	f.entries[dir+"/"+entry.Name] = entry
	f.entries[dir].Extended = nil
	if inverted, err := s3a.getVersionIdFormat("b", "k"); err != nil || inverted {
		t.Fatalf("missing pointer: inverted = %t, err = %v, want legacy", inverted, err)
	}
	f.entries[dir].Extended = map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")}
	var recompute *filer_pb.Recompute
	f.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
		recompute = req.Mutations[len(req.Mutations)-1].GetRecompute()
	}
	routeToOwner(s3a)
	r := httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("new"))
	id, _, code, _ := s3a.putVersionedObject(r, "b", "k", r.Body, "")
	if code != s3err.ErrNone || isNewFormatVersionId(id) || latestVersionId(f) != id {
		t.Fatalf("PUT = %v, version %q, latest %q, want the new legacy version current", code, id, latestVersionId(f))
	}
	if !recompute.GetDescending() || recompute.GetExcludeName() != "v_null" || recompute.GetOnlyIfCurrentName() != "" {
		t.Fatalf("legacy write must exclude the marker even on a name-only owner: %v", recompute)
	}
}

func TestVersionedPutDoesNotGuessFormatOnLookupError(t *testing.T) {
	f, s3a := newVersionedPutFiler(t)
	routeToOwner(s3a)
	f.lookupFailKey = "/buckets/b/k.versions"
	f.lookupErr = errors.New("version directory lookup failed")
	r := httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("new"))
	_, _, code, _ := s3a.putVersionedObject(r, "b", "k", r.Body, "")
	if code != s3err.ErrInternalError || f.txnCount != 0 {
		t.Fatalf("PUT = %v, transactions = %d, want InternalError before commit", code, f.txnCount)
	}
}

// A delete marker minted after a routed PUT's id but committed before the
// PUT's transaction must not stay latest over the accepted write.
func TestVersionedRoutedPutAfterNewerDeleteMarkerBecomesLatest(t *testing.T) {
	filerImpl, s3a := newVersionedPutFiler(t)
	filerAddr := s3a.option.Filers[0]
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)

	markerId, firstPut := "", ""
	filerImpl.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
		if markerId != "" {
			return
		}
		firstPut = req.Mutations[0].Entry.Name
		markerId = generateVersionId(true)
		markerName := "v_" + markerId
		filerImpl.entries["/buckets/b/k.versions/"+markerName] = &filer_pb.Entry{
			Name:       markerName,
			Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{
				s3_constants.ExtVersionIdKey:    []byte(markerId),
				s3_constants.ExtDeleteMarkerKey: []byte("true"),
			},
		}
		pointer := filerImpl.entries["/buckets/b/k.versions"]
		pointer.Extended[s3_constants.ExtLatestVersionIdKey] = []byte(markerId)
		pointer.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte(markerName)
	}

	r := httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("new"))
	versionId, _, code, _ := s3a.putVersionedObject(r, "b", "k", r.Body, "")
	if code != s3err.ErrNone {
		t.Fatalf("PUT = %v", code)
	}
	if got := latestVersionId(filerImpl); got != versionId {
		t.Fatalf("latest version = %q, want the returned version %q (delete marker %q)", got, versionId, markerId)
	}
	if compareVersionIds(markerId, versionId) <= 0 {
		t.Fatalf("version %q does not order after delete marker %q", versionId, markerId)
	}
	filerImpl.mu.Lock()
	defer filerImpl.mu.Unlock()
	if _, ok := filerImpl.entries["/buckets/b/k.versions/"+firstPut]; ok && firstPut != s3a.getVersionFileName(versionId) {
		t.Fatalf("refused attempt %s left a version file", firstPut)
	}
}

// A null object from before versioning stays at the key's path when versions are
// written over it. After the suspension it is still not the current version, so
// a conditional write is checked on the version the pointer names.
func TestSuspendedConditionalWriteIsCheckedOnTheCurrentVersion(t *testing.T) {
	for _, write := range []string{"PutObject", "CompleteMultipartUpload"} {
		for etag, want := range map[string]s3err.ErrorCode{"abc123": s3err.ErrNone, "nulletag": s3err.ErrPreconditionFailed} {
			f, s3a := newVersionedPutFiler(t) // the current version has the ETag abc123
			f.entries["/buckets/b"].Extended[s3_constants.ExtVersioningKey] = []byte(s3_constants.VersioningSuspended)
			f.entries["/buckets/b/k"] = &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{FileSize: 1},
				Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("nulletag")}}
			routeToOwner(s3a)
			r := httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("new"))
			r.Header.Set(s3_constants.IfMatch, `"`+etag+`"`)
			var code s3err.ErrorCode
			if write == "PutObject" {
				_, code, _ = s3a.putSuspendedVersioningObject(r, "b", "k", r.Body, "")
			} else {
				cond, _ := buildWriteCondition(r)
				_, err := s3a.writeMultipartObject(t.Context(), s3a.objectWriteOwner("b", "k"), s3a.objectRouteKey("b", "k"), "/buckets/b", "k", nil, nil, nil, cond, "/buckets/b/k.versions", s3a.suspendedNullFinalize("b", "k"))
				if errors.Is(err, errObjectPrecondition) {
					code = s3err.ErrPreconditionFailed
				} else if err != nil {
					t.Fatal(err)
				}
			}
			if code != want {
				t.Errorf("%s with If-Match %s = %v, want %v", write, etag, code, want)
			}
			if want == s3err.ErrNone && f.txnCount != 1 {
				t.Errorf("%s took %d transactions, want 1", write, f.txnCount)
			}
		}
	}
}
