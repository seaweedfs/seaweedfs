package s3api

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// stampingFiler answers each commit with its log stamp, as a filer that
// returns log_ts_ns does.
type stampingFiler struct {
	*ambiguousPutFiler
	last atomic.Int64
	skew time.Duration // how far this filer's clock runs behind

	beforeRename func(entries map[string]*filer_pb.Entry)
}

func newStampingFiler(t *testing.T) *stampingFiler {
	t.Helper()
	return &stampingFiler{ambiguousPutFiler: &ambiguousPutFiler{
		volume: startFakeVolumeServer(t),
		apply:  true,
		entries: map[string]*filer_pb.Entry{
			"/buckets/b": {Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
		},
	}}
}

func (f *stampingFiler) stamp() int64 {
	return f.last.Add(1) + time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC).Add(-f.skew).UnixNano()
}

func (f *stampingFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	resp, err := f.ambiguousPutFiler.CreateEntry(ctx, req)
	if resp != nil && resp.Error == "" {
		resp.LogTsNs = f.stamp()
	}
	return resp, err
}

func (f *stampingFiler) ObjectTransaction(ctx context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	resp, err := f.ambiguousPutFiler.ObjectTransaction(ctx, req)
	if resp != nil && resp.Error == "" {
		resp.LogTsNs = f.stamp()
	}
	return resp, err
}

func (f *stampingFiler) UpdateEntry(ctx context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	resp, err := f.ambiguousPutFiler.UpdateEntry(ctx, req)
	if resp != nil {
		resp.LogTsNs = f.stamp()
		resp.MetadataEvent = &filer_pb.SubscribeMetadataResponse{Directory: req.Directory,
			EventNotification: &filer_pb.EventNotification{NewEntry: cloneProtoEntry(req.Entry)}}
	}
	return resp, err
}

func (f *stampingFiler) lastStamp() int64 {
	return f.last.Load() + time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC).Add(-f.skew).UnixNano()
}

const testObjectNotificationXML = `<NotificationConfiguration>
  <QueueConfiguration><Id>created-in</Id><Queue>arn:aws:sqs:::raw</Queue><Event>s3:ObjectCreated:*</Event>
    <Filter><S3Key><FilterRule><Name>prefix</Name><Value>in/</Value></FilterRule></S3Key></Filter></QueueConfiguration>
  <QueueConfiguration><Id>puts</Id><Queue>arn:aws:sqs:::orders</Queue><Event>s3:ObjectCreated:Put</Event>
    <Filter><S3Key><FilterRule><Name>prefix</Name><Value>out/</Value></FilterRule></S3Key></Filter></QueueConfiguration>
  <QueueConfiguration><Id>removed</Id><Queue>arn:aws:sqs:::raw</Queue><Event>s3:ObjectRemoved:*</Event></QueueConfiguration>
  <QueueConfiguration><Id>multipart</Id><Queue>arn:aws:sqs:::raw</Queue><Event>s3:MultipartUpload:*</Event><Event>s3:ObjectCreated:CompleteMultipartUpload</Event>
    <Filter><S3Key><FilterRule><Name>prefix</Name><Value>parts/</Value></FilterRule></S3Key></Filter></QueueConfiguration>
  <QueueConfiguration><Id>stale</Id><Queue>arn:aws:sqs:::removed-target</Queue><Event>s3:ObjectCreated:*</Event>
    <Filter><S3Key><FilterRule><Name>prefix</Name><Value>stale/</Value></FilterRule></S3Key></Filter></QueueConfiguration>
  <QueueConfiguration><Id>changes</Id><Queue>arn:aws:sqs:::raw</Queue>
    <Event>s3:ObjectTagging:*</Event><Event>s3:ObjectAcl:Put</Event><Event>s3:ObjectRetention:Put</Event></QueueConfiguration>
  <QueueConfiguration><Id>expired</Id><Queue>arn:aws:sqs:::raw</Queue><Event>s3:LifecycleExpiration:*</Event></QueueConfiguration>
</NotificationConfiguration>`

// withNotifications gives s3a bucket b with testObjectNotificationXML, the
// test targets and a publisher that acks everything.
func withNotifications(t *testing.T, s3a *S3ApiServer, config *BucketConfig) *fakeNotificationPublisher {
	t.Helper()
	parsed, err := s3notification.ParseConfiguration([]byte(testObjectNotificationXML))
	require.NoError(t, err)
	config.Name, config.Owner, config.Notification = "b", "owner-id", parsed
	if s3a.bucketConfigCache == nil {
		s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	}
	s3a.bucketConfigCache.Set("b", config)
	publisher := &fakeNotificationPublisher{}
	s3a.notificationPublisher = publisher
	require.NoError(t, s3a.loadNotificationTargetsFromBytes([]byte(testNotificationTargets)))
	return publisher
}

// eventRecord is the columns of a published record the tests look at.
type eventRecord struct {
	Target                                   string
	Name, Region, Principal, SourceIP, Owner string
	Key, ETag, VersionID                     string
	Size                                     *int64
	Sequencer                                int64
}

// publishedRecords reads each published record, keyed by configuration_id.
// Every record must also render as the JSON a destination receives.
func publishedRecords(t *testing.T, publisher *fakeNotificationPublisher) map[string]eventRecord {
	t.Helper()
	records := map[string]eventRecord{}
	for _, m := range publisher.published() {
		v := m.Value
		str := func(column string) string { return v.Fields[column].GetStringValue() }
		record := eventRecord{
			Target: m.Target,
			Name:   str(s3notification.ColumnEventName), Region: str(s3notification.ColumnAwsRegion),
			Principal: str(s3notification.ColumnPrincipalID), SourceIP: str(s3notification.ColumnSourceIP),
			Owner: str(s3notification.ColumnBucketOwner), Key: str(s3notification.ColumnObjectKey),
			ETag: str(s3notification.ColumnObjectETag), VersionID: str(s3notification.ColumnObjectVersionID),
			Sequencer: v.Fields[s3notification.ColumnSequencer].GetInt64Value(),
		}
		if size, ok := v.Fields[s3notification.ColumnObjectSize]; ok {
			n := size.GetInt64Value()
			record.Size = &n
		}
		require.Equal(t, "b/"+record.Key, string(m.Key), "message key")
		_, err := s3notification.Render(v)
		require.NoError(t, err)
		records[str(s3notification.ColumnConfigurationID)] = record
	}
	return records
}

func TestPublishObjectEventToTheRuleItMatches(t *testing.T) {
	s3a := &S3ApiServer{option: &S3ApiServerOption{}}
	publisher := withNotifications(t, s3a, &BucketConfig{})

	r := httptest.NewRequest(http.MethodPut, "/b/in/x", nil)
	r.RemoteAddr = "10.0.3.17:5555"
	r = r.WithContext(s3_constants.SetIdentityNameInContext(r.Context(), "alice"))
	publish := func(name, key string, logTsNs int64) {
		s3a.publishObjectEvent(r, s3notification.Event{Name: name, Bucket: "b", Key: key, Size: 5, ETag: "abc", LogTsNs: logTsNs})
	}
	publish(s3notification.EventObjectCreatedPut, "in/x", 42)
	publish(s3notification.EventObjectCreatedPut, "out/x", 43)
	publish(s3notification.EventObjectCreatedCopy, "out/y", 44)  // the out/ rule takes only Put
	publish(s3notification.EventObjectCreatedPut, "stale/x", 45) // its target no longer resolves
	publish(s3notification.EventObjectRemovedDelete, "out/x", 46)

	records := publishedRecords(t, publisher)
	require.Len(t, records, 3)
	for id, want := range map[string]struct {
		target, name, key string
		sequencer         int64
	}{
		"created-in": {"raw", "ObjectCreated:Put", "in/x", 42},
		"puts":       {"orders", "ObjectCreated:Put", "out/x", 43},
		"removed":    {"raw", "ObjectRemoved:Delete", "out/x", 46},
	} {
		record := records[id]
		require.Equal(t, want.target, record.Target, id)
		require.Equal(t, want.name, record.Name, id)
		require.Equal(t, want.key, record.Key, id)
		require.Equal(t, want.sequencer, record.Sequencer, id)
		require.Equal(t, "us-east-1", record.Region)
		require.Equal(t, "alice", record.Principal)
		require.Equal(t, "10.0.3.17", record.SourceIP)
		require.Equal(t, "owner-id", record.Owner)
	}
}

func TestPublishObjectEventReportsTheConfiguredRegion(t *testing.T) {
	s3a := &S3ApiServer{option: &S3ApiServerOption{Region: "eu-west-1"}}
	publisher := withNotifications(t, s3a, &BucketConfig{})
	r := httptest.NewRequest(http.MethodPut, "/b/in/x", nil)
	s3a.publishObjectEvent(r, s3notification.Event{Name: s3notification.EventObjectCreatedPut, Bucket: "b", Key: "in/x", LogTsNs: 1})
	require.Equal(t, "eu-west-1", publishedRecords(t, publisher)["created-in"].Region)
}

func TestPublishObjectEventIgnoresAClientSentAccountHeader(t *testing.T) {
	s3a := &S3ApiServer{option: &S3ApiServerOption{}}
	publisher := withNotifications(t, s3a, &BucketConfig{})
	r := httptest.NewRequest(http.MethodPut, "/b/in/x", nil)
	r.Header.Set(s3_constants.AmzAccountId, "someone-else")
	s3a.publishObjectEvent(r, s3notification.Event{Name: s3notification.EventObjectCreatedPut, Bucket: "b", Key: "in/x", LogTsNs: 1})
	require.Equal(t, "anonymous", publishedRecords(t, publisher)["created-in"].Principal)
}

func TestPublishObjectEventWithoutAStampUsesTheGatewayClock(t *testing.T) {
	s3a := &S3ApiServer{option: &S3ApiServerOption{}}
	publisher := withNotifications(t, s3a, &BucketConfig{})
	before := time.Now().UnixNano()
	s3a.publishObjectEvent(httptest.NewRequest(http.MethodDelete, "/b/k", nil), s3notification.Event{
		Name: s3notification.EventObjectRemovedDelete, Bucket: "b", Key: "k",
	})
	record := publishedRecords(t, publisher)["removed"]
	require.GreaterOrEqual(t, record.Sequencer, before)
}

func TestPublishObjectEventSkipsBucketsWithoutRules(t *testing.T) {
	s3a := &S3ApiServer{option: &S3ApiServerOption{}, bucketConfigCache: NewBucketConfigCache(time.Minute)}
	publisher := &fakeNotificationPublisher{}
	s3a.notificationPublisher = publisher
	s3a.bucketConfigCache.Set("plain", &BucketConfig{Name: "plain"})
	s3a.publishObjectEvent(httptest.NewRequest(http.MethodPut, "/plain/k", nil), s3notification.Event{
		Name: s3notification.EventObjectCreatedPut, Bucket: "plain", Key: "k",
	})
	require.Empty(t, publisher.published())
}

func TestNoteObjectCommitKeepsTheLatestStamp(t *testing.T) {
	r, commit := withObjectCommit(httptest.NewRequest(http.MethodPut, "/b/k", nil))
	noteObjectCommit(r.Context(), 20, 5)
	noteObjectCommit(r.Context(), 10, 7)
	logTsNs, size := commit.noted()
	require.Equal(t, int64(20), logTsNs)
	require.Equal(t, int64(7), size)

	// A request that did not ask for it records nothing and does not panic.
	noteObjectCommit(context.Background(), 1, 1)
}

func TestPutToFilerNotesTheCommitStamp(t *testing.T) {
	util_http.InitGlobalHttpClient()
	for _, routed := range []bool{false, true} {
		filerImpl := newStampingFiler(t)
		addr := startFakeFiler(t, filerImpl)
		s3a := newPutTestServer(t, addr)
		if routed {
			s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
		}
		r, commit := withObjectCommit(httptest.NewRequest(http.MethodPut, "/b/o", nil))
		_, code, _ := s3a.putToFiler(r, "/buckets/b/o", strings.NewReader("hello world"), "b", "o", 1, 0, nil, false, "")
		require.Equal(t, s3err.ErrNone, code)
		logTsNs, size := commit.noted()
		require.Equal(t, filerImpl.lastStamp(), logTsNs, "routed=%v", routed)
		require.Equal(t, int64(len("hello world")), size)
	}
}

func TestPutObjectHandlerPublishesObjectCreatedPut(t *testing.T) {
	util_http.InitGlobalHttpClient()
	filerImpl := newStampingFiler(t)
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))
	s3a.iam = &IdentityAccessManagement{}
	publisher := withNotifications(t, s3a, &BucketConfig{})

	r := httptest.NewRequest(http.MethodPut, "/b/in/red%20flower.jpg", strings.NewReader("hello"))
	r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "in/red flower.jpg"})
	w := httptest.NewRecorder()
	s3a.PutObjectHandler(w, r)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	records := publishedRecords(t, publisher)
	require.Len(t, records, 1)
	sum := md5.Sum([]byte("hello"))
	object := records["created-in"]
	require.Equal(t, "in/red flower.jpg", object.Key)
	require.Equal(t, int64(5), *object.Size)
	require.Equal(t, hex.EncodeToString(sum[:]), object.ETag)
	require.Equal(t, filerImpl.lastStamp(), object.Sequencer)
	require.Equal(t, "ObjectCreated:Put", records["created-in"].Name)
}

func TestPutObjectHandlerDoesNotPublishAFailedWrite(t *testing.T) {
	util_http.InitGlobalHttpClient()
	filerImpl := newStampingFiler(t)
	filerImpl.respError = "disk full"
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))
	s3a.iam = &IdentityAccessManagement{}
	publisher := withNotifications(t, s3a, &BucketConfig{})

	r := httptest.NewRequest(http.MethodPut, "/b/in/x", strings.NewReader("hello"))
	r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "in/x"})
	w := httptest.NewRecorder()
	s3a.PutObjectHandler(w, r)
	require.NotEqual(t, http.StatusOK, w.Code)
	require.Empty(t, publisher.published())
}

// writeClockFiler notes the gateway clock when the member named x is written.
type writeClockFiler struct {
	*stampingFiler
	wroteX atomic.Int64
}

func (f *writeClockFiler) ObjectTransaction(ctx context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	for _, m := range req.Mutations {
		if m.GetEntry().GetName() == "x" {
			f.wroteX.Store(time.Now().UnixNano())
		}
	}
	return f.stampingFiler.ObjectTransaction(ctx, req)
}

// A folder member gets no filer stamp. Its event takes the gateway's clock as it
// is written, not as its batch is published, so that a later change to the key
// still orders after it.
func TestExtractedFolderEventIsStampedWhenWritten(t *testing.T) {
	util_http.InitGlobalHttpClient()
	filerImpl := &writeClockFiler{stampingFiler: newStampingFiler(t)}
	addr := startFakeFiler(t, filerImpl)
	s3a := newPutTestServer(t, addr)
	s3a.iam = &IdentityAccessManagement{}
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
	publisher := withNotifications(t, s3a, &BucketConfig{})

	archive := makeTarArchive(t, &tar.Header{Name: "d/", Typeflag: tar.TypeDir}, &tar.Header{Name: "d/x"})
	r := httptest.NewRequest(http.MethodPut, "/b/in/archive", bytes.NewReader(archive))
	r.Header.Set(s3_constants.AmzMetaSnowballAutoExtract, "true")
	r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "in/archive"})
	w := httptest.NewRecorder()
	s3a.PutObjectHandler(w, r)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	sequencers := map[string]int64{}
	for _, m := range publisher.published() {
		sequencers[m.Value.Fields[s3notification.ColumnObjectKey].GetStringValue()] = m.Value.Fields[s3notification.ColumnSequencer].GetInt64Value()
	}
	require.NotZero(t, filerImpl.wroteX.Load())
	require.Contains(t, sequencers, "in/d/")
	require.LessOrEqual(t, sequencers["in/d/"], filerImpl.wroteX.Load(), "stamped after the next member was written")
}

// Each member an extraction writes is published as created, also when the
// request fails on a later one.
func TestExtractPublishesObjectCreatedPerMember(t *testing.T) {
	util_http.InitGlobalHttpClient()
	zipped := makeZipArchive(t, map[string]string{"x": "hello", "sub/y": "world!"})
	for _, tc := range []struct {
		name, versioning string
		archive          []byte
		status           int
		want             map[string]int64
	}{
		{"zip", "", zipped, http.StatusOK, map[string]int64{"in/x": 5, "in/sub/y": 6}},
		{"versioned", s3_constants.VersioningEnabled, zipped, http.StatusOK, map[string]int64{"in/x": 5, "in/sub/y": 6}},
		{"tar with a folder", "", makeTarArchive(t, &tar.Header{Name: "d/", Typeflag: tar.TypeDir}, &tar.Header{Name: "d/x"}),
			http.StatusOK, map[string]int64{"in/d/": 0, "in/d/x": 14}},
		{"failed request", "", makeTarArchive(t, &tar.Header{Name: "x"}, &tar.Header{Name: "../y"}),
			http.StatusBadRequest, map[string]int64{"in/x": 12}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filerImpl := newStampingFiler(t)
			addr := startFakeFiler(t, filerImpl)
			s3a := newPutTestServer(t, addr)
			s3a.iam = &IdentityAccessManagement{}
			s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
			publisher := withNotifications(t, s3a, &BucketConfig{Versioning: tc.versioning})

			r := httptest.NewRequest(http.MethodPut, "/b/in/archive", bytes.NewReader(tc.archive))
			r.Header.Set(s3_constants.AmzMetaSnowballAutoExtract, "true")
			r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "in/archive"})
			w := httptest.NewRecorder()
			s3a.PutObjectHandler(w, r)
			require.Equal(t, tc.status, w.Code, w.Body.String())

			published := publisher.published()
			require.Len(t, published, len(tc.want), "one event per member")
			got := map[string]int64{}
			for _, m := range published {
				column := func(name string) string { return m.Value.Fields[name].GetStringValue() }
				key := column(s3notification.ColumnObjectKey)
				require.Equal(t, "ObjectCreated:Put", column(s3notification.ColumnEventName))
				require.NotEmpty(t, column(s3notification.ColumnObjectETag), key)
				require.Equal(t, tc.versioning == s3_constants.VersioningEnabled, column(s3notification.ColumnObjectVersionID) != "", key)
				got[key] = m.Value.Fields[s3notification.ColumnObjectSize].GetInt64Value()
			}
			require.Equal(t, tc.want, got)
		})
	}
}

// routedNotificationServer is a gateway whose writes to bucket b route to one
// stamping owner filer, with the test notification rules on b.
func routedNotificationServer(t *testing.T, versioning string) (*S3ApiServer, *stampingFiler, *fakeNotificationPublisher) {
	t.Helper()
	util_http.InitGlobalHttpClient()
	filerImpl := newStampingFiler(t)
	addr := startFakeFiler(t, filerImpl)
	s3a := newPutTestServer(t, addr)
	s3a.iam = &IdentityAccessManagement{}
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
	publisher := withNotifications(t, s3a, &BucketConfig{Versioning: versioning, Ownership: s3_constants.OwnershipObjectWriter})
	return s3a, filerImpl, publisher
}

// skewedOwnerServer is a gateway whose default filer's clock runs an hour
// behind the owner filer its writes to bucket b route to.
func skewedOwnerServer(t *testing.T, versioning string) (s3a *S3ApiServer, owner, other *stampingFiler, publisher *fakeNotificationPublisher) {
	t.Helper()
	util_http.InitGlobalHttpClient()
	owner = newStampingFiler(t)
	other = newStampingFiler(t)
	other.volume = owner.volume
	other.skew = time.Hour
	ownerAddr := startFakeFiler(t, owner)
	s3a = newPutTestServer(t, startFakeFiler(t, other))
	s3a.iam = &IdentityAccessManagement{}
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, ownerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{ownerAddr}, 1)
	publisher = withNotifications(t, s3a, &BucketConfig{Versioning: versioning, Ownership: s3_constants.OwnershipObjectWriter})
	return s3a, owner, other, publisher
}

// A suspended delete's marker is written to the gateway's default filer,
// whose clock here runs an hour behind the owner's. The delete's sequencer
// must still follow the PUT's, so it comes from the owner.
func TestSuspendedDeleteIsSequencedOnTheOwner(t *testing.T) {
	s3a, owner, other, publisher := skewedOwnerServer(t, s3_constants.VersioningSuspended)
	for _, f := range []*stampingFiler{owner, other} {
		f.entries["/buckets/b/in/x"+s3_constants.VersionsFolder] = &filer_pb.Entry{
			Name: "x" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{},
		}
	}

	w := httptest.NewRecorder()
	s3a.PutObjectHandler(w, objectRequest(http.MethodPut, "in/x", "", "v1"))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	deleteObject(t, s3a, "in/x", "")

	records := publishedRecords(t, publisher)
	put, del := records["created-in"], records["removed"]
	require.Equal(t, "ObjectRemoved:DeleteMarkerCreated", del.Name)
	require.Greater(t, del.Sequencer, put.Sequencer, "the delete sorts before the PUT it follows")
}

func objectRequest(method, object, query, body string) *http.Request {
	target := "/b/" + object
	if query != "" {
		target += "?" + query
	}
	r := httptest.NewRequest(method, target, strings.NewReader(body))
	return mux.SetURLVars(r, map[string]string{"bucket": "b", "object": object})
}

func TestCopyObjectHandlerPublishesObjectCreatedCopy(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		t.Run("versioning="+versioning, func(t *testing.T) {
			s3a, filerImpl, publisher := routedNotificationServer(t, versioning)
			s3a.bucketConfigCache.Set("src", &BucketConfig{Name: "src", Ownership: s3_constants.OwnershipObjectWriter})
			filerImpl.entries["/buckets/src/obj"] = &filer_pb.Entry{
				Name: "obj", Content: []byte("copied"),
				Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: uint64(len("copied"))},
			}

			r := objectRequest(http.MethodPut, "in/dst", "", "")
			r.Header.Set("X-Amz-Copy-Source", "/src/obj")
			w := httptest.NewRecorder()
			s3a.CopyObjectHandler(w, r)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			record, ok := publishedRecords(t, publisher)["created-in"]
			require.True(t, ok, "no record for the copy")
			require.Equal(t, "ObjectCreated:Copy", record.Name)
			require.Equal(t, "in/dst", record.Key)
			require.Equal(t, int64(len("copied")), *record.Size)
			sum := md5.Sum([]byte("copied"))
			require.Equal(t, hex.EncodeToString(sum[:]), record.ETag)
			require.Equal(t, filerImpl.lastStamp(), record.Sequencer)
			require.Equal(t, w.Header().Get("x-amz-version-id"), record.VersionID)
		})
	}
}

func TestSelfCopyPublishesObjectCreatedCopy(t *testing.T) {
	s3a, filerImpl, publisher := routedNotificationServer(t, "")
	filerImpl.entries["/buckets/b/in/obj"] = &filer_pb.Entry{
		Name: "obj", Content: []byte("same"),
		Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4},
	}
	r := objectRequest(http.MethodPut, "in/obj", "", "")
	r.Header.Set("X-Amz-Copy-Source", "/b/in/obj")
	r.Header.Set(s3_constants.AmzUserMetaDirective, DirectiveReplace)
	r.Header.Set("X-Amz-Meta-Color", "red")
	w := httptest.NewRecorder()
	s3a.CopyObjectHandler(w, r)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	record, ok := publishedRecords(t, publisher)["created-in"]
	require.True(t, ok, "no record for the self-copy")
	require.Equal(t, "ObjectCreated:Copy", record.Name)
	require.Equal(t, int64(4), *record.Size)
	require.Equal(t, filerImpl.lastStamp(), record.Sequencer)
}

func TestCompleteMultipartUploadHandlerPublishesObjectCreated(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		t.Run("versioning="+versioning, func(t *testing.T) {
			s3a, filerImpl, publisher := routedNotificationServer(t, versioning)
			out, code := s3a.createMultipartUpload(objectRequest(http.MethodPost, "in/mp", "uploads", ""),
				&s3.CreateMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("in/mp")})
			require.Equal(t, s3err.ErrNone, code)
			w := httptest.NewRecorder()
			s3a.PutObjectPartHandler(w, objectRequest(http.MethodPut, "in/mp", "partNumber=1&uploadId="+*out.UploadId, "multipart body"))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			require.Len(t, w.Header()["ETag"], 1)
			body := `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + w.Header()["ETag"][0] + `</ETag></Part></CompleteMultipartUpload>`
			complete := objectRequest(http.MethodPost, "in/mp", "uploadId="+*out.UploadId, body)
			w = httptest.NewRecorder()
			s3a.CompleteMultipartUploadHandler(w, complete)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			records := publishedRecords(t, publisher)
			require.Len(t, records, 1, "only the ObjectCreated:* rule matches")
			record := records["created-in"]
			require.Equal(t, "ObjectCreated:CompleteMultipartUpload", record.Name)
			require.Equal(t, int64(len("multipart body")), *record.Size)
			require.True(t, strings.HasSuffix(record.ETag, "-1"), record.ETag)
			require.Equal(t, filerImpl.lastStamp(), record.Sequencer)
			require.Equal(t, w.Header().Get("x-amz-version-id"), record.VersionID)

			// A retry answered from the committed object creates nothing new.
			w = httptest.NewRecorder()
			s3a.CompleteMultipartUploadHandler(w, objectRequest(http.MethodPost, "in/mp", "uploadId="+*out.UploadId, body))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			require.Len(t, publisher.published(), 1, "a retried completion must not publish again")
		})
	}
}

// multipartRecords are the published records of the multipart rule, in order.
func multipartRecords(publisher *fakeNotificationPublisher) []*schema_pb.RecordValue {
	var records []*schema_pb.RecordValue
	for _, m := range publisher.published() {
		if m.Value.Fields[s3notification.ColumnConfigurationID].GetStringValue() == "multipart" {
			records = append(records, m.Value)
		}
	}
	return records
}

func TestMultipartUploadPublishesItsPartsAndCompletion(t *testing.T) {
	s3a, filerImpl, publisher := routedNotificationServer(t, "")
	filerImpl.entries["/buckets/b/src"] = &filer_pb.Entry{
		Name: "src", Content: []byte("copied part"),
		Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: uint64(len("copied part"))},
	}
	out, code := s3a.createMultipartUpload(objectRequest(http.MethodPost, "parts/big", "uploads", ""),
		&s3.CreateMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("parts/big")})
	require.Equal(t, s3err.ErrNone, code)
	uploadID := *out.UploadId

	w := httptest.NewRecorder()
	s3a.PutObjectPartHandler(w, objectRequest(http.MethodPut, "parts/big", "partNumber=1&uploadId="+uploadID, "uploaded part"))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Len(t, w.Header()["ETag"], 1)
	uploadedETag := w.Header()["ETag"][0]
	partStamp := filerImpl.lastStamp()

	// an inline source is re-read through the stream path, a chunked one copies its chunks
	filerImpl.volume.mu.Lock()
	filerImpl.volume.stored["7,01637037d6"] = []byte("chunked part")
	filerImpl.volume.mu.Unlock()
	filerImpl.entries["/buckets/b/chunked-src"] = &filer_pb.Entry{
		Name:       "chunked-src",
		Chunks:     []*filer_pb.FileChunk{{FileId: "7,01637037d6", Size: uint64(len("chunked part")), ModifiedTsNs: 1}},
		Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: uint64(len("chunked part"))},
	}
	var copiedETags []string
	for i, source := range []string{"/b/src", "/b/chunked-src"} {
		copyPart := objectRequest(http.MethodPut, "parts/big", fmt.Sprintf("partNumber=%d&uploadId=%s", i+2, uploadID), "")
		copyPart.Header.Set("X-Amz-Copy-Source", source)
		w = httptest.NewRecorder()
		s3a.CopyObjectPartHandler(w, copyPart)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Len(t, w.Header()["ETag"], 1)
		copiedETags = append(copiedETags, w.Header()["ETag"][0])
	}

	// one part: a part before the last must be 5 MiB
	body := `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + uploadedETag + `</ETag></Part></CompleteMultipartUpload>`
	w = httptest.NewRecorder()
	s3a.CompleteMultipartUploadHandler(w, objectRequest(http.MethodPost, "parts/big", "uploadId="+uploadID, body))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	records := multipartRecords(publisher)
	require.Len(t, records, 4)
	str := func(r *schema_pb.RecordValue, column string) string { return r.Fields[column].GetStringValue() }
	for i, want := range []struct {
		name, etag string
		number     int32
		size       int64
	}{
		{"MultipartUpload:PartUploaded", uploadedETag, 1, int64(len("uploaded part"))},
		{"MultipartUpload:PartCopied", copiedETags[0], 2, int64(len("copied part"))},
		{"MultipartUpload:PartCopied", copiedETags[1], 3, int64(len("chunked part"))},
	} {
		r := records[i]
		require.Equal(t, want.name, str(r, s3notification.ColumnEventName))
		require.Equal(t, "parts/big", str(r, s3notification.ColumnObjectKey))
		require.Equal(t, uploadID, str(r, s3notification.ColumnUploadID))
		require.Equal(t, want.number, r.Fields[s3notification.ColumnPartNumber].GetInt32Value())
		require.Equal(t, want.size, r.Fields[s3notification.ColumnPartSize].GetInt64Value())
		require.Equal(t, strings.Trim(want.etag, `"`), str(r, s3notification.ColumnPartETag))
		_, hasSize := r.Fields[s3notification.ColumnObjectSize]
		require.False(t, hasSize, "a part event has no object size")
	}
	require.Equal(t, partStamp, records[0].Fields[s3notification.ColumnSequencer].GetInt64Value(), "the part's filer stamp")
	require.Equal(t, "ObjectCreated:CompleteMultipartUpload", str(records[3], s3notification.ColumnEventName))
	require.Equal(t, uploadID, str(records[3], s3notification.ColumnUploadID))
	_, hasPart := records[3].Fields[s3notification.ColumnPartNumber]
	require.False(t, hasPart, "a completion names no part")
}

func TestAbortMultipartUploadPublishesAborted(t *testing.T) {
	s3a, _, publisher := routedNotificationServer(t, "")
	out, code := s3a.createMultipartUpload(objectRequest(http.MethodPost, "parts/gone", "uploads", ""),
		&s3.CreateMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("parts/gone")})
	require.Equal(t, s3err.ErrNone, code)

	w := httptest.NewRecorder()
	s3a.AbortMultipartUploadHandler(w, objectRequest(http.MethodDelete, "parts/gone", "uploadId="+*out.UploadId, ""))
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	records := multipartRecords(publisher)
	require.Len(t, records, 1)
	require.Equal(t, "MultipartUpload:Aborted", records[0].Fields[s3notification.ColumnEventName].GetStringValue())
	require.Equal(t, *out.UploadId, records[0].Fields[s3notification.ColumnUploadID].GetStringValue())

	// aborting an upload that is gone publishes nothing
	w = httptest.NewRecorder()
	s3a.AbortMultipartUploadHandler(w, objectRequest(http.MethodDelete, "parts/gone", "uploadId="+*out.UploadId, ""))
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	require.Len(t, multipartRecords(publisher), 1)
}

// An abort that found the upload before a completion removed it lands on
// the completed object: it answers 204 but publishes no Aborted.
func TestAbortOfCompletedUploadPublishesNothing(t *testing.T) {
	s3a, filerImpl, publisher := routedNotificationServer(t, "")
	out, code := s3a.createMultipartUpload(objectRequest(http.MethodPost, "parts/done", "uploads", ""),
		&s3.CreateMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("parts/done")})
	require.Equal(t, s3err.ErrNone, code)
	uploadID := *out.UploadId
	uploadPath := "/buckets/b/" + s3_constants.MultipartUploadsFolder + "/" + uploadID
	uploadEntry := filerImpl.entries[uploadPath]
	require.NotNil(t, uploadEntry)

	w := httptest.NewRecorder()
	s3a.PutObjectPartHandler(w, objectRequest(http.MethodPut, "parts/done", "partNumber=1&uploadId="+uploadID, "part"))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	body := `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + w.Header()["ETag"][0] + `</ETag></Part></CompleteMultipartUpload>`
	w = httptest.NewRecorder()
	s3a.CompleteMultipartUploadHandler(w, objectRequest(http.MethodPost, "parts/done", "uploadId="+uploadID, body))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Len(t, multipartRecords(publisher), 2)

	filerImpl.entries[uploadPath] = uploadEntry
	w = httptest.NewRecorder()
	s3a.AbortMultipartUploadHandler(w, objectRequest(http.MethodDelete, "parts/done", "uploadId="+uploadID, ""))
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	require.Len(t, multipartRecords(publisher), 2, "a completed upload was not aborted")
	require.NotNil(t, filerImpl.entries["/buckets/b/parts/done"], "the completed object stays")
}

// A second abort that read the upload before the first one removed it still
// answers 204, but publishes no second Aborted.
func TestConcurrentAbortsPublishOneAborted(t *testing.T) {
	s3a, filerImpl, publisher := routedNotificationServer(t, "")
	out, code := s3a.createMultipartUpload(objectRequest(http.MethodPost, "parts/twice", "uploads", ""),
		&s3.CreateMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("parts/twice")})
	require.Equal(t, s3err.ErrNone, code)
	uploadID := *out.UploadId
	uploadPath := "/buckets/b/" + s3_constants.MultipartUploadsFolder + "/" + uploadID
	uploadEntry := filerImpl.entries[uploadPath]
	require.NotNil(t, uploadEntry)

	abort := func() {
		w := httptest.NewRecorder()
		s3a.AbortMultipartUploadHandler(w, objectRequest(http.MethodDelete, "parts/twice", "uploadId="+uploadID, ""))
		require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	}
	abort()
	require.Len(t, multipartRecords(publisher), 1)

	filerImpl.entries[uploadPath] = uploadEntry
	filerImpl.txnCheck = func(*filer_pb.ObjectTransactionRequest) { delete(filerImpl.entries, uploadPath) }
	abort()
	require.Len(t, multipartRecords(publisher), 1, "the upload was aborted once")
}

func TestRemovedEventName(t *testing.T) {
	marker := deleteMutationResult{versionId: "m1", deleteMarker: true, logTsNs: 7}
	require.Equal(t, s3notification.EventObjectRemovedDeleteMarkerCreated, removedEvent("b", "k", "", marker).Name)
	// Deleting a marker by its version id removes it rather than creating one.
	require.Equal(t, s3notification.EventObjectRemovedDelete, removedEvent("b", "k", "m1", marker).Name)
	require.Equal(t, s3notification.EventObjectRemovedDelete, removedEvent("b", "k", "", deleteMutationResult{}).Name)
	event := removedEvent("b", "k", "", marker)
	require.Equal(t, "m1", event.VersionID)
	require.Equal(t, int64(7), event.LogTsNs)
}

func deleteObject(t *testing.T, s3a *S3ApiServer, object, versionId string) *httptest.ResponseRecorder {
	t.Helper()
	query := ""
	if versionId != "" {
		query = "versionId=" + versionId
	}
	w := httptest.NewRecorder()
	s3a.DeleteObjectHandler(w, objectRequest(http.MethodDelete, object, query, ""))
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	return w
}

func TestDeleteObjectHandlerPublishesObjectRemoved(t *testing.T) {
	t.Run("unversioned", func(t *testing.T) {
		s3a, filerImpl, publisher := routedNotificationServer(t, "")
		deleteObject(t, s3a, "in/x", "")
		record := publishedRecords(t, publisher)["removed"]
		require.Equal(t, "ObjectRemoved:Delete", record.Name)
		require.Equal(t, "in/x", record.Key)
		require.Nil(t, record.Size)
		require.Empty(t, record.VersionID)
		require.Equal(t, filerImpl.lastStamp(), record.Sequencer)
	})
	t.Run("versioned, no version id", func(t *testing.T) {
		s3a, filerImpl, publisher := routedNotificationServer(t, s3_constants.VersioningEnabled)
		w := deleteObject(t, s3a, "in/x", "")
		record := publishedRecords(t, publisher)["removed"]
		require.Equal(t, "ObjectRemoved:DeleteMarkerCreated", record.Name)
		require.NotEmpty(t, record.VersionID)
		require.Equal(t, w.Header().Get("x-amz-version-id"), record.VersionID)
		require.Equal(t, filerImpl.lastStamp(), record.Sequencer)
	})
	t.Run("versioned, one version", func(t *testing.T) {
		s3a, filerImpl, publisher := routedNotificationServer(t, s3_constants.VersioningEnabled)
		w := httptest.NewRecorder()
		s3a.PutObjectHandler(w, objectRequest(http.MethodPut, "in/x", "", "v1"))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		versionId := w.Header().Get("x-amz-version-id")
		publisher.messages = nil

		deleteObject(t, s3a, "in/x", versionId)
		record := publishedRecords(t, publisher)["removed"]
		require.Equal(t, "ObjectRemoved:Delete", record.Name)
		require.Equal(t, versionId, record.VersionID)
		require.Equal(t, filerImpl.lastStamp(), record.Sequencer)
	})
	t.Run("suspended, no version id", func(t *testing.T) {
		s3a, filerImpl, publisher := routedNotificationServer(t, s3_constants.VersioningSuspended)
		filerImpl.entries["/buckets/b/in/x"+s3_constants.VersionsFolder] = &filer_pb.Entry{
			Name: "x" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{},
		}
		deleteObject(t, s3a, "in/x", "")
		record := publishedRecords(t, publisher)["removed"]
		require.Equal(t, "ObjectRemoved:DeleteMarkerCreated", record.Name)
		require.Equal(t, "null", record.VersionID)
	})
}

func TestDeleteMultipleObjectsHandlerPublishesOneEventPerKey(t *testing.T) {
	s3a, _, publisher := routedNotificationServer(t, "")
	body := `<Delete><Object><Key>in/a</Key></Object><Object><Key>in/b c</Key></Object><Object><Key>bad/../x</Key></Object></Delete>`
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/b?delete", strings.NewReader(body))
	sum := md5.Sum([]byte(body))
	r.Header.Set("Content-Md5", base64.StdEncoding.EncodeToString(sum[:]))
	s3a.DeleteMultipleObjectsHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b"}))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	var keys []string
	for _, m := range publisher.published() {
		keys = append(keys, string(m.Key))
	}
	require.ElementsMatch(t, []string{"b/in/a", "b/in/b c"}, keys, "a key that failed to delete publishes nothing")
	require.Equal(t, 1, publisher.calls, "the keys' events share one wait")
}

func TestPostPolicyBucketHandlerPublishesObjectCreatedPost(t *testing.T) {
	util_http.InitGlobalHttpClient()
	filerImpl := newStampingFiler(t)
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))
	s3a.iam = &IdentityAccessManagement{hashes: make(map[string]*sync.Pool), hashCounters: make(map[string]*int32)}
	require.NoError(t, s3a.iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{}))
	s3a.bucketRegistry = NewBucketRegistry(s3a)
	s3a.bucketRegistry.setMetadataCache(&BucketMetaData{Name: "b"})
	publisher := withNotifications(t, s3a, &BucketConfig{})

	now := time.Now().UTC()
	policy := fmt.Sprintf(`{"expiration":"%s","conditions":[{"bucket":"b"},["eq","$key","in/post.txt"]]}`, now.Add(time.Hour).Format("2006-01-02T15:04:05.000Z"))
	var buf bytes.Buffer
	form := multipart.NewWriter(&buf)
	for name, value := range map[string]string{
		"key":              "in/post.txt",
		"x-amz-credential": fmt.Sprintf("ANYKEY/%s/us-east-1/s3/aws4_request", now.Format(yyyymmdd)),
		"x-amz-algorithm":  "AWS4-HMAC-SHA256",
		"x-amz-date":       now.Format(iso8601Format),
		"policy":           base64.StdEncoding.EncodeToString([]byte(policy)),
		"x-amz-signature":  "00",
	} {
		require.NoError(t, form.WriteField(name, value))
	}
	file, err := form.CreateFormFile("file", "post.txt")
	require.NoError(t, err)
	_, err = file.Write([]byte("posted"))
	require.NoError(t, err)
	require.NoError(t, form.Close())

	r := httptest.NewRequest(http.MethodPost, "/b", &buf)
	r.Header.Set("Content-Type", form.FormDataContentType())
	r = mux.SetURLVars(r, map[string]string{"bucket": "b"})
	w := httptest.NewRecorder()
	s3a.PostPolicyBucketHandler(w, r)
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())

	records := publishedRecords(t, publisher)
	require.Len(t, records, 1, "only the ObjectCreated:* rule matches a POST")
	record := records["created-in"]
	require.Equal(t, "ObjectCreated:Post", record.Name)
	require.Equal(t, int64(len("posted")), *record.Size)
	require.Equal(t, filerImpl.lastStamp(), record.Sequencer)
}

// putObjectThroughHandler writes object with body through the PUT handler.
func putObjectThroughHandler(t *testing.T, s3a *S3ApiServer, object, body string) {
	t.Helper()
	w := httptest.NewRecorder()
	s3a.PutObjectHandler(w, objectRequest(http.MethodPut, object, "", body))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
}

func TestObjectTaggingHandlersPublishTaggingEvents(t *testing.T) {
	s3a, filerImpl, publisher := routedNotificationServer(t, "")
	putObjectThroughHandler(t, s3a, "meta/t", "tagged")

	tagging := `<Tagging><TagSet><Tag><Key>color</Key><Value>red</Value></Tag></TagSet></Tagging>`
	w := httptest.NewRecorder()
	s3a.PutObjectTaggingHandler(w, objectRequest(http.MethodPut, "meta/t", "tagging", tagging))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	record := publishedRecords(t, publisher)["changes"]
	require.Equal(t, "ObjectTagging:Put", record.Name)
	require.Equal(t, "meta/t", record.Key)
	require.Equal(t, int64(len("tagged")), *record.Size)
	sum := md5.Sum([]byte("tagged"))
	require.Equal(t, hex.EncodeToString(sum[:]), record.ETag)
	require.Equal(t, filerImpl.lastStamp(), record.Sequencer, "the tag update's filer stamp")

	w = httptest.NewRecorder()
	s3a.DeleteObjectTaggingHandler(w, objectRequest(http.MethodDelete, "meta/t", "tagging", ""))
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	record = publishedRecords(t, publisher)["changes"]
	require.Equal(t, "ObjectTagging:Delete", record.Name)
	require.Equal(t, filerImpl.lastStamp(), record.Sequencer)
}

func TestPutObjectAclHandlerPublishesOnlyAChange(t *testing.T) {
	s3a, _, publisher := routedNotificationServer(t, "")
	putObjectThroughHandler(t, s3a, "meta/a", "acl")
	countAcl := func() int {
		n := 0
		for _, m := range publisher.published() {
			if m.Value.Fields[s3notification.ColumnEventName].GetStringValue() == "ObjectAcl:Put" {
				n++
			}
		}
		return n
	}

	for i, want := range []int{1, 1} {
		r := objectRequest(http.MethodPut, "meta/a", "acl", "")
		r.Body = http.NoBody
		r.Header.Set(s3_constants.AmzCannedAcl, "authenticated-read")
		w := httptest.NewRecorder()
		s3a.PutObjectAclHandler(w, r)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Equal(t, want, countAcl(), "after PutObjectAcl %d", i+1)
	}
}

func TestPutObjectAclIsSequencedOnTheOwner(t *testing.T) {
	for _, versioning := range []string{"", s3_constants.VersioningEnabled} {
		t.Run("versioning="+versioning, func(t *testing.T) {
			s3a, owner, _, publisher := skewedOwnerServer(t, versioning)
			putObjectThroughHandler(t, s3a, "meta/a", "acl")

			r := objectRequest(http.MethodPut, "meta/a", "acl", "")
			r.Body = http.NoBody
			r.Header.Set(s3_constants.AmzCannedAcl, "authenticated-read")
			w := httptest.NewRecorder()
			s3a.PutObjectAclHandler(w, r)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			record := publishedRecords(t, publisher)["changes"]
			require.Equal(t, "ObjectAcl:Put", record.Name)
			require.Equal(t, owner.lastStamp(), record.Sequencer, "the ACL update's stamp comes from the owner")
		})
	}
}

func TestPutObjectRetentionHandlerPublishesRetention(t *testing.T) {
	s3a, owner, _, publisher := skewedOwnerServer(t, s3_constants.VersioningEnabled)
	config, _ := s3a.bucketConfigCache.Get("b")
	config.ObjectLockConfig = &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled}
	putObjectThroughHandler(t, s3a, "meta/r", "locked")

	until := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	body := `<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>` + until + `</RetainUntilDate></Retention>`
	w := httptest.NewRecorder()
	s3a.PutObjectRetentionHandler(w, objectRequest(http.MethodPut, "meta/r", "retention", body))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	record := publishedRecords(t, publisher)["changes"]
	require.Equal(t, "ObjectRetention:Put", record.Name)
	require.Equal(t, "meta/r", record.Key)
	require.Equal(t, int64(len("locked")), *record.Size)
	require.NotEmpty(t, record.VersionID)
	require.Equal(t, owner.lastStamp(), record.Sequencer, "the retention update's stamp comes from the owner")
}

// AtomicRenameEntry moves the entry within the fake's map.
func (f *stampingFiler) AtomicRenameEntry(ctx context.Context, req *filer_pb.AtomicRenameEntryRequest) (*filer_pb.AtomicRenameEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.beforeRename != nil {
		f.beforeRename(f.entries)
	}
	oldPath, newPath := req.OldDirectory+"/"+req.OldName, req.NewDirectory+"/"+req.NewName
	entry, ok := f.entries[oldPath]
	if !ok {
		return nil, filer_pb.ErrNotFound
	}
	if req.SourceCondition != nil && !putConditionSatisfied(req.SourceCondition, entry) {
		return nil, status.Errorf(codes.FailedPrecondition, "%s: %v", oldPath, filer_pb.ErrPreconditionFailed)
	}
	delete(f.entries, oldPath)
	entry.Name = req.NewName
	f.entries[newPath] = entry
	return &filer_pb.AtomicRenameEntryResponse{}, nil
}

func TestRenameObjectHandlerPublishesRemovedAndCreated(t *testing.T) {
	s3a, _, publisher := routedNotificationServer(t, "")
	putObjectThroughHandler(t, s3a, "in/from", "moved")
	publisher.mu.Lock()
	publisher.messages = nil
	publisher.mu.Unlock()

	r := objectRequest(http.MethodPut, "in/to", "renameObject", "")
	r.Header.Set(s3_constants.AmzRenameSource, "in/from")
	w := httptest.NewRecorder()
	before := time.Now().UnixNano()
	s3a.RenameObjectHandler(w, r)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	records := publishedRecords(t, publisher)
	require.Len(t, records, 2)
	require.Equal(t, "ObjectRemoved:Delete", records["removed"].Name)
	require.Equal(t, "in/from", records["removed"].Key)
	created := records["created-in"]
	require.Equal(t, "ObjectCreated:Put", created.Name)
	require.Equal(t, "in/to", created.Key)
	require.Equal(t, int64(len("moved")), *created.Size)
	sum := md5.Sum([]byte("moved"))
	require.Equal(t, hex.EncodeToString(sum[:]), created.ETag)
	require.GreaterOrEqual(t, created.Sequencer, before)
	require.Equal(t, created.Sequencer, records["removed"].Sequencer, "both events take the stamp read under the rename's locks")
}
