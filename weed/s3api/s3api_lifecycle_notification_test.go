package s3api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_lifecycle_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

// lifecycleVerdict is one lifecycle verdict on object as the worker sends it,
// and sends again.
func lifecycleVerdict(t *testing.T, s3a *S3ApiServer, object, versionId string, kind s3_lifecycle_pb.ActionKind) (send func() s3_lifecycle_pb.LifecycleDeleteOutcome) {
	t.Helper()
	entry, err := s3a.getObjectEntry("b", object, versionId)
	require.NoError(t, err)
	identity := computeEntryIdentity(entry)
	return func() s3_lifecycle_pb.LifecycleDeleteOutcome {
		resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
			Bucket: "b", ObjectPath: object, VersionId: versionId, ActionKind: kind, ExpectedIdentity: identity,
		})
		require.NoError(t, err)
		return resp.Outcome
	}
}

// lifecycleExpire runs one lifecycle verdict on object.
func lifecycleExpire(t *testing.T, s3a *S3ApiServer, object, versionId string, kind s3_lifecycle_pb.ActionKind) s3_lifecycle_pb.LifecycleDeleteOutcome {
	t.Helper()
	return lifecycleVerdict(t, s3a, object, versionId, kind)()
}

func (f *fakeNotificationPublisher) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.messages = nil
}

func putLifecycleTestObject(t *testing.T, s3a *S3ApiServer, object, body string) string {
	t.Helper()
	w := httptest.NewRecorder()
	s3a.PutObjectHandler(w, objectRequest(http.MethodPut, object, "", body))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	return w.Header().Get("x-amz-version-id")
}

// What a lifecycle expiration deletes is published as LifecycleExpiration,
// from S3 itself rather than a client, and never as ObjectRemoved.
func TestLifecycleExpirationPublishesWhatItDeleted(t *testing.T) {
	versionsDir := func(f *stampingFiler) {
		f.entries["/buckets/b/in/x"+s3_constants.VersionsFolder] = &filer_pb.Entry{
			Name: "x" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{},
		}
	}
	for _, tc := range []struct {
		versioning, name string
		markerVersion    bool
	}{
		{"", "LifecycleExpiration:Delete", false},
		{s3_constants.VersioningEnabled, "LifecycleExpiration:DeleteMarkerCreated", true},
		{s3_constants.VersioningSuspended, "LifecycleExpiration:DeleteMarkerCreated", true},
	} {
		t.Run("current version "+tc.versioning, func(t *testing.T) {
			s3a, f, publisher := routedNotificationServer(t, tc.versioning)
			if tc.versioning != "" {
				versionsDir(f)
			}
			putLifecycleTestObject(t, s3a, "in/x", "v1")
			publisher.reset()

			expire := lifecycleVerdict(t, s3a, "in/x", "", s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS)
			require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, expire())
			records := publishedRecords(t, publisher)
			require.Len(t, records, 1, "only the lifecycle rule matches: %v", records)
			expired := records["expired"]
			require.Equal(t, tc.name, expired.Name)
			require.Equal(t, "in/x", expired.Key)
			require.Equal(t, "s3.amazonaws.com", expired.Principal)
			require.Equal(t, "s3.amazonaws.com", expired.SourceIP)
			require.Equal(t, tc.markerVersion, expired.VersionID != "", "version id %q", expired.VersionID)
			require.NotZero(t, expired.Sequencer)
			require.Nil(t, expired.Size, "a lifecycle expiration carries no object size")
			require.Empty(t, expired.ETag)

			if tc.versioning != "" {
				// a repeat finds the marker already latest and publishes nothing more
				publisher.reset()
				expire()
				require.Empty(t, publisher.published())
			}
		})
	}

	t.Run("object with keys under it", func(t *testing.T) {
		s3a, f, publisher := routedNotificationServer(t, "")
		f.entries["/buckets/b/in/x"] = &filer_pb.Entry{
			Name: "x", IsDirectory: true, Content: []byte("v1"), Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 2},
			Extended: map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")},
		}
		f.entries["/buckets/b/in/x/y"] = &filer_pb.Entry{Name: "y", Attributes: &filer_pb.FuseAttributes{}}

		require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, lifecycleExpire(t, s3a, "in/x", "", s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS))
		expired := publishedRecords(t, publisher)["expired"]
		require.Equal(t, "LifecycleExpiration:Delete", expired.Name)
		require.Equal(t, "in/x", expired.Key)
		require.Equal(t, f.lastStamp(), expired.Sequencer, "the owner's commit stamp orders the event")
	})

	t.Run("noncurrent version", func(t *testing.T) {
		s3a, f, publisher := routedNotificationServer(t, s3_constants.VersioningEnabled)
		versionsDir(f)
		older := putLifecycleTestObject(t, s3a, "in/x", "v1")
		putLifecycleTestObject(t, s3a, "in/x", "v2")
		require.NotEmpty(t, older)
		publisher.reset()

		require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, lifecycleExpire(t, s3a, "in/x", older, s3_lifecycle_pb.ActionKind_NONCURRENT_DAYS))
		expired := publishedRecords(t, publisher)["expired"]
		require.Equal(t, "LifecycleExpiration:Delete", expired.Name)
		require.Equal(t, older, expired.VersionID)
		require.Equal(t, f.lastStamp(), expired.Sequencer, "the owner's commit stamp orders the event")
	})
}
