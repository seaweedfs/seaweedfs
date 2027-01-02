package s3api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_lifecycle_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

const copiesTestPolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::a/*"]}]}`

// versionsFiler stamps what it stores, as a filer does, and keeps the events.
type versionsFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu      sync.Mutex
	clock   int64
	entries map[string]*filer_pb.Entry
	// afterLookup runs once, between the read of an entry and the answer. It is
	// not on the test's goroutine, so it must not end the test.
	afterLookup func()
	lookups     int
	lookupErr   error
}

func (f *versionsFiler) setLookupErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lookupErr = err
}

func (f *versionsFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	f.lookups++
	entry := f.entries[path.Join(req.Directory, req.Name)]
	hook := f.afterLookup
	f.afterLookup = nil
	lookupErr := f.lookupErr
	f.mu.Unlock()
	if lookupErr != nil {
		return nil, lookupErr
	}
	if hook != nil {
		hook()
	}
	if entry == nil {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
}

// store stamps entry and returns the event of the change.
func (f *versionsFiler) store(dir string, entry *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.storeLocked(dir, entry)
}

func (f *versionsFiler) storeLocked(dir string, entry *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
	f.clock++
	stored := proto.Clone(entry).(*filer_pb.Entry)
	stored.CommitTsNs = f.clock
	key := path.Join(dir, entry.Name)
	event := &filer_pb.SubscribeMetadataResponse{Directory: dir, TsNs: f.clock, EventNotification: &filer_pb.EventNotification{OldEntry: f.entries[key], NewEntry: stored, NewParentPath: dir}}
	f.entries[key] = stored
	return event
}

func (f *versionsFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.clock++
	resp := &filer_pb.UpdateEntryResponse{LogTsNs: f.clock}
	updated := proto.Clone(req.Entry).(*filer_pb.Entry)
	stored := f.entries[path.Join(req.Directory, req.Entry.Name)]
	updated.CommitTsNs = stored.GetCommitTsNs()
	if !proto.Equal(stored, updated) {
		f.clock++ // the stamp is later than LogTsNs by any amount
		resp.MetadataEvent = f.storeLocked(req.Directory, req.Entry)
	}
	return resp, nil
}

func (f *versionsFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.store(req.Directory, req.Entry)
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *versionsFiler) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.clock++
	key := path.Join(req.Directory, req.Name)
	deleted := f.entries[key]
	delete(f.entries, key)
	return &filer_pb.DeleteEntryResponse{MetadataEvent: &filer_pb.SubscribeMetadataResponse{
		Directory: req.Directory, EventNotification: &filer_pb.EventNotification{OldEntry: deleted},
	}}, nil
}

func (f *versionsFiler) ObjectTransaction(_ context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range req.Mutations {
		entry := proto.Clone(f.entries[path.Join(m.Directory, m.Name)]).(*filer_pb.Entry)
		if entry.Extended == nil {
			entry.Extended = make(map[string][]byte)
		}
		for k, v := range m.SetExtended {
			entry.Extended[k] = v
		}
		for _, k := range m.DeleteExtended {
			delete(entry.Extended, k)
		}
		f.storeLocked(m.Directory, entry)
	}
	return &filer_pb.ObjectTransactionResponse{LogTsNs: f.clock}, nil
}

// bucketVersion is a bucket entry whose ownership tells the version.
func bucketVersion(ownership, policy string) *filer_pb.Entry {
	entry := bucketEntryWithPolicy("a", policy)
	entry.IsDirectory, entry.Attributes = true, &filer_pb.FuseAttributes{}
	if entry.Extended == nil {
		entry.Extended = make(map[string][]byte)
	}
	entry.Extended[s3_constants.ExtOwnershipKey] = []byte(ownership)
	return entry
}

var (
	olderVersion = bucketVersion(s3_constants.OwnershipObjectWriter, copiesTestPolicy)
	newerVersion = bucketVersion(s3_constants.OwnershipBucketOwnerEnforced, "")
)

func newBucketCopiesTestServer(t *testing.T, filers ...*versionsFiler) (*S3ApiServer, *integration.IAMManager) {
	t.Helper()
	var addresses []pb.ServerAddress
	for _, f := range filers {
		f.entries = make(map[string]*filer_pb.Entry)
		addresses = append(addresses, startFakeFiler(t, f))
	}
	s3a := newPutTestServer(t, addresses...)
	s3a.iam = &IdentityAccessManagement{}
	mirror := newTestIAMManager(t)
	s3a.iam.SetIAMIntegration(NewS3IAMIntegration(mirror, ""))
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.bucketRegistry = NewBucketRegistry(s3a)
	return s3a, mirror
}

func deliverBucketEvent(t *testing.T, s3a *S3ApiServer, event *filer_pb.SubscribeMetadataResponse) {
	t.Helper()
	assert.NoError(t, s3a.onBucketMetadataChange("/buckets", event.EventNotification.OldEntry, event.EventNotification.NewEntry))
}

// requireNewerVersion checks each place that is made from the bucket's entry.
func requireNewerVersion(t *testing.T, s3a *S3ApiServer, mirror *integration.IAMManager) {
	t.Helper()
	config, code := s3a.getBucketConfig("a")
	require.Equal(t, s3err.ErrNone, code)
	require.Equal(t, s3_constants.OwnershipBucketOwnerEnforced, config.Ownership)
	require.Nil(t, config.BucketPolicy)
	metadata, code := s3a.bucketRegistry.GetBucketMetadata("a")
	require.Equal(t, s3err.ErrNone, code)
	require.Equal(t, s3_constants.OwnershipBucketOwnerEnforced, metadata.ObjectOwnership)
	require.False(t, s3a.policyEngine.HasPolicyForBucket("a"))
	wrote, err := mirror.EnsureBucketPolicy(context.Background(), "a", []byte(copiesTestPolicy))
	require.NoError(t, err)
	require.True(t, wrote, "the older policy is in the IAM mirror")
}

func loadBothCaches(t *testing.T, s3a *S3ApiServer) {
	t.Helper()
	_, code := s3a.getBucketConfig("a")
	require.Equal(t, s3err.ErrNone, code)
	_, code = s3a.bucketRegistry.GetBucketMetadata("a")
	require.Equal(t, s3err.ErrNone, code)
}

// An event that is handled after a newer change took effect here does not undo it.
func TestLateBucketEventKeepsNewerVersion(t *testing.T) {
	f := &versionsFiler{}
	s3a, mirror := newBucketCopiesTestServer(t, f)
	created := f.store("/buckets", olderVersion)
	tagged := f.store("/buckets", olderVersion)
	changed := f.store("/buckets", newerVersion)
	loadBothCaches(t, s3a)

	for _, late := range []*filer_pb.SubscribeMetadataResponse{created, tagged} {
		deliverBucketEvent(t, s3a, late)
		requireNewerVersion(t, s3a, mirror)
		require.NoError(t, mirror.RemoveBucketPolicy(context.Background(), "a"))
	}
	deliverBucketEvent(t, s3a, changed)
	requireNewerVersion(t, s3a, mirror)
}

// A change that lands between the read of a bucket and its answer is not lost.
func TestBucketReadOvertakenByChange(t *testing.T) {
	for name, load := range map[string]func(s3a *S3ApiServer){
		"config":   func(s3a *S3ApiServer) { s3a.getBucketConfig("a") },
		"registry": func(s3a *S3ApiServer) { s3a.bucketRegistry.GetBucketMetadata("a") },
		"metadata": func(s3a *S3ApiServer) { _, _ = s3a.getBucketMetadata("a") },
	} {
		t.Run(name, func(t *testing.T) {
			f := &versionsFiler{}
			s3a, mirror := newBucketCopiesTestServer(t, f)
			f.store("/buckets", olderVersion)
			f.afterLookup = func() { deliverBucketEvent(t, s3a, f.store("/buckets", newerVersion)) }
			load(s3a)
			requireNewerVersion(t, s3a, mirror)
		})
	}
}

// A bucket that was made while it was looked up is not remembered as missing.
func TestMissingBucketOvertakenByCreation(t *testing.T) {
	f := &versionsFiler{}
	s3a, mirror := newBucketCopiesTestServer(t, f)
	f.afterLookup = func() {
		assert.NoError(t, s3a.mkdirExclusive("/buckets", "a", func(entry *filer_pb.Entry) { entry.Extended = newerVersion.Extended }))
		s3a.rereadBucket("a", 0)
	}
	s3a.getBucketConfig("a")
	requireNewerVersion(t, s3a, mirror)
}

// What this gateway changes itself counts at once, and events of what was before
// do not undo it.
func TestOwnBucketChangeKeepsNewerVersion(t *testing.T) {
	setOwnership := func(t *testing.T, s3a *S3ApiServer) {
		assert.Equal(t, s3err.ErrNone, s3a.updateBucketConfig("a", func(config *BucketConfig) error {
			config.Ownership = s3_constants.OwnershipBucketOwnerEnforced
			return nil
		}))
	}
	f := &versionsFiler{}
	s3a, mirror := newBucketCopiesTestServer(t, f)
	created := f.store("/buckets", olderVersion)
	loadBothCaches(t, s3a)
	require.True(t, s3a.policyEngine.HasPolicyForBucket("a"))

	// Another request reads the bucket before the changes, and gets its answer after them.
	f.afterLookup = func() {
		setOwnership(t, s3a)
		assert.NoError(t, s3a.deleteBucketPolicy("a"))
		assert.False(t, s3a.policyEngine.HasPolicyForBucket("a"))
	}
	s3a.bucketConfigCache.Remove("a")
	s3a.getBucketConfig("a")
	deliverBucketEvent(t, s3a, created)
	requireNewerVersion(t, s3a, mirror)
}

// A filer that does not have a bucket yet that was just made here does not make it
// a missing one.
func TestNewBucketMissingOnOneFiler(t *testing.T) {
	behind, ahead := &versionsFiler{}, &versionsFiler{}
	s3a, mirror := newBucketCopiesTestServer(t, behind, ahead)
	_, code := s3a.getBucketConfig("a")
	require.Equal(t, s3err.ErrNoSuchBucket, code)
	ahead.store("/buckets", newerVersion)
	s3a.rereadBucket("a", 0)
	requireNewerVersion(t, s3a, mirror)
}

// The filer sends no event for the delete of a bucket that is gone already. The
// bucket can have been made again by then.
func TestBucketDeletedWithoutEvent(t *testing.T) {
	f := &versionsFiler{}
	s3a, mirror := newBucketCopiesTestServer(t, f)
	former := f.store("/buckets", olderVersion)
	loadBothCaches(t, s3a)
	for range 2 {
		_, err := f.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/buckets", Name: "a"})
		require.NoError(t, err)
	}
	s3a.removeBucketCopy("a", nil)
	_, code := s3a.getBucketConfig("a")
	require.Equal(t, s3err.ErrNoSuchBucket, code)
	require.False(t, s3a.policyEngine.HasPolicyForBucket("a"))

	deliverBucketEvent(t, s3a, &filer_pb.SubscribeMetadataResponse{EventNotification: &filer_pb.EventNotification{OldEntry: former.EventNotification.NewEntry}})
	deliverBucketEvent(t, s3a, f.store("/buckets", newerVersion))
	loadBothCaches(t, s3a)
	s3a.removeBucketCopy("a", nil)
	requireNewerVersion(t, s3a, mirror)
}

func TestDeletedBucketMadeAgain(t *testing.T) {
	f := &versionsFiler{}
	s3a, mirror := newBucketCopiesTestServer(t, f)
	former := f.store("/buckets", olderVersion)
	deleted := &filer_pb.SubscribeMetadataResponse{EventNotification: &filer_pb.EventNotification{OldEntry: former.EventNotification.NewEntry}}
	loadBothCaches(t, s3a)

	r := mux.SetURLVars(httptest.NewRequest(http.MethodDelete, "/a", nil), map[string]string{"bucket": "a"})
	s3a.option.AllowDeleteBucketNotEmpty = true
	rr := httptest.NewRecorder()
	s3a.DeleteBucketHandler(rr, r)
	require.Equal(t, http.StatusNoContent, rr.Code)
	deliverBucketEvent(t, s3a, former)
	_, code := s3a.getBucketConfig("a")
	require.Equal(t, s3err.ErrNoSuchBucket, code)
	require.False(t, s3a.policyEngine.HasPolicyForBucket("a"))

	again := f.store("/buckets", newerVersion)
	deliverBucketEvent(t, s3a, again)
	loadBothCaches(t, s3a)
	deliverBucketEvent(t, s3a, former)
	deliverBucketEvent(t, s3a, deleted)
	requireNewerVersion(t, s3a, mirror)
}

// A filer that does not have a change yet does not bring back what was before,
// also if the bucket was not cached when the change was announced.
func TestBucketReadFromFilerThatIsBehind(t *testing.T) {
	behind, ahead := &versionsFiler{}, &versionsFiler{}
	s3a, mirror := newBucketCopiesTestServer(t, behind, ahead)
	behind.store("/buckets", olderVersion)
	ahead.store("/buckets", olderVersion)
	deliverBucketEvent(t, s3a, ahead.store("/buckets", newerVersion))
	requireNewerVersion(t, s3a, mirror)

	// The newest version is at hand for a cache that was not filled yet.
	require.NoError(t, mirror.RemoveBucketPolicy(context.Background(), "a"))
	s3a.bucketRegistry.RemoveBucketMetadata("a")
	s3a.bucketConfigCache.Remove("a")
	ahead.mu.Lock()
	asked := ahead.lookups
	ahead.mu.Unlock()
	requireNewerVersion(t, s3a, mirror)
	ahead.mu.Lock()
	require.Equal(t, asked, ahead.lookups)
	ahead.mu.Unlock()
}

// A bucket is not given up because the filers that answer do not have it yet, but
// it is when all of them say so.
func TestKnownBucketMissingOnFilersThatAnswer(t *testing.T) {
	behind, ahead := &versionsFiler{}, &versionsFiler{}
	s3a, _ := newBucketCopiesTestServer(t, behind, ahead)
	deliverBucketEvent(t, s3a, ahead.store("/buckets", olderVersion))
	loadBothCaches(t, s3a)
	ahead.setLookupErr(status.Error(codes.Unavailable, "restarting"))
	s3a.bucketConfigCache.Remove("a")
	s3a.bucketRegistry.RemoveBucketMetadata("a")
	loadBothCaches(t, s3a)
	require.True(t, s3a.policyEngine.HasPolicyForBucket("a"))

	s3a.bucketCopies.get("a").confirmed = time.Now().Add(-2 * bucketCopyTTL)
	s3a.bucketConfigCache.Remove("a")
	_, code := s3a.getBucketConfig("a")
	require.Equal(t, s3err.ErrNoSuchBucket, code)

	ahead.setLookupErr(nil)
	s3a.rereadBucket("a", 0)
	loadBothCaches(t, s3a)
	_, err := ahead.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/buckets", Name: "a"})
	require.NoError(t, err)
	s3a.bucketConfigCache.Remove("a")
	_, code = s3a.getBucketConfig("a")
	require.Equal(t, s3err.ErrNoSuchBucket, code)
	require.False(t, s3a.policyEngine.HasPolicyForBucket("a"))
}

// A bucket that is gone on all filers does not come back with a read from before.
func TestReadFromBeforeABucketWasFoundGone(t *testing.T) {
	f := &versionsFiler{}
	s3a, _ := newBucketCopiesTestServer(t, f)
	former := f.store("/buckets", olderVersion).EventNotification.NewEntry
	loadBothCaches(t, s3a)
	since := s3a.bucketCopies.changes.Load()
	_, err := f.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/buckets", Name: "a"})
	require.NoError(t, err)
	s3a.removeBucketCopy("a", nil)
	_, code := s3a.getBucketConfig("a")
	require.Equal(t, s3err.ErrNoSuchBucket, code)

	counts := &bucketCopy{}
	require.Equal(t, bucketReadSettled, s3a.settleBucketRead("a", former, since, askedOneFiler, func(c *bucketCopy) { counts = c }))
	require.Nil(t, counts)
	require.False(t, s3a.policyEngine.HasPolicyForBucket("a"))

	f.store("/buckets", newerVersion)
	s3a.bucketConfigCache.RemoveNegativeCache("a")
	loadBothCaches(t, s3a)
}

// An update that changes nothing leaves the version as it was, so the event of the
// bucket's deletion still counts.
func TestBucketDeletedAfterUpdateWithoutChange(t *testing.T) {
	same := func(config *BucketConfig) error { return nil }
	for name, update := range map[string]func(s3a *S3ApiServer) error{
		"entry": func(s3a *S3ApiServer) error {
			return s3a.updateBucketEntry(context.Background(), "a", func(*filer_pb.Entry) error { return nil })
		},
		"config": func(s3a *S3ApiServer) error {
			if code := s3a.updateBucketConfig("a", same); code != s3err.ErrNone {
				return errors.New(s3err.GetAPIError(code).Code)
			}
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := &versionsFiler{}
			s3a, _ := newBucketCopiesTestServer(t, f)
			stored := f.store("/buckets", olderVersion).EventNotification.NewEntry
			loadBothCaches(t, s3a)
			require.NoError(t, update(s3a))
			require.Equal(t, stored.CommitTsNs, s3a.bucketCopies.get("a").stampNs)
			c, outcome := s3a.applyBucketEvent(stored, true)
			require.Equal(t, bucketEventApplied, outcome)
			require.True(t, c.deleted)
			require.False(t, s3a.policyEngine.HasPolicyForBucket("a"))
		})
	}
}

// The version of an own update has the filer's stamp.
func TestOwnBucketUpdateHasStampOfFiler(t *testing.T) {
	f := &versionsFiler{}
	s3a, _ := newBucketCopiesTestServer(t, f)
	f.store("/buckets", olderVersion)
	require.NoError(t, s3a.deleteBucketPolicy("a"))
	f.mu.Lock()
	defer f.mu.Unlock()
	require.Equal(t, f.entries["/buckets/a"].CommitTsNs, s3a.bucketCopies.get("a").stampNs)
}

// The order of stamps is not a dead end: a version that no filer has any more
// gives way, at once if the bucket was not cached, and else when its time is up.
func TestBucketVersionThatNoFilerHas(t *testing.T) {
	f := &versionsFiler{}
	s3a, _ := newBucketCopiesTestServer(t, f)
	stored := f.store("/buckets", newerVersion)
	lost := proto.Clone(olderVersion).(*filer_pb.Entry)
	lost.CommitTsNs = stored.TsNs + 100
	deliverBucketEvent(t, s3a, &filer_pb.SubscribeMetadataResponse{EventNotification: &filer_pb.EventNotification{NewEntry: lost}})
	config, code := s3a.getBucketConfig("a")
	require.Equal(t, s3err.ErrNone, code)
	require.Equal(t, s3_constants.OwnershipBucketOwnerEnforced, config.Ownership)

	deliverBucketEvent(t, s3a, &filer_pb.SubscribeMetadataResponse{EventNotification: &filer_pb.EventNotification{NewEntry: lost}})
	s3a.bucketConfigCache.Remove("a")
	config, _ = s3a.getBucketConfig("a")
	require.Equal(t, s3_constants.OwnershipObjectWriter, config.Ownership, "it is newer as far as known")
	s3a.bucketCopies.get("a").confirmed = time.Now().Add(-2 * bucketCopyTTL)
	s3a.bucketConfigCache.Remove("a")
	config, _ = s3a.getBucketConfig("a")
	require.Equal(t, s3_constants.OwnershipBucketOwnerEnforced, config.Ownership)
	require.False(t, s3a.policyEngine.HasPolicyForBucket("a"))
}

// In whatever order the versions come, and by whichever way, the newest stays.
func TestBucketVersionsInAnyOrder(t *testing.T) {
	type arrival struct {
		version int
		read    bool
	}
	var orders [][]arrival
	var permute func(order []arrival, left []int)
	permute = func(order []arrival, left []int) {
		if len(left) == 0 {
			orders = append(orders, append([]arrival(nil), order...))
			return
		}
		for i, version := range left {
			rest := append(append([]int(nil), left[:i]...), left[i+1:]...)
			permute(append(order, arrival{version, false}), rest)
			permute(append(order, arrival{version, true}), rest)
		}
	}
	permute(nil, []int{0, 1, 2, 3})

	f := &versionsFiler{}
	s3a, _ := newBucketCopiesTestServer(t, f)
	tables := bucketVersion(s3_constants.OwnershipObjectWriter, "")
	tables.Extended[s3tables.ExtendedKeyTableBucket] = []byte("true")
	versions := []*filer_pb.SubscribeMetadataResponse{
		f.store("/buckets", olderVersion), f.store("/buckets", tables), f.store("/buckets", olderVersion), f.store("/buckets", newerVersion),
	}
	for _, resident := range []bool{false, true} {
		for _, order := range orders {
			s3a.bucketCopies = bucketCopies{}
			s3a.bucketConfigCache.Clear()
			s3a.bucketRegistry.RemoveBucketMetadata("a")
			if resident {
				s3a.settleBucketRead("a", versions[order[0].version].EventNotification.NewEntry, 0, askedOneFiler, func(c *bucketCopy) {
					s3a.bucketConfigCache.Set("a", s3a.newBucketConfigFromEntry("a", c.entry))
				})
			}
			for _, a := range order {
				if a.read {
					s3a.settleBucketRead("a", versions[a.version].EventNotification.NewEntry, s3a.bucketCopies.changes.Load(), askedOneFiler, nil)
				} else {
					deliverBucketEvent(t, s3a, versions[a.version])
				}
			}
			config, code := s3a.getBucketConfig("a")
			require.Equal(t, s3err.ErrNone, code)
			require.Equal(t, s3_constants.OwnershipBucketOwnerEnforced, config.Ownership, "%v", order)
			require.False(t, s3a.isTableBucket("a"), "%v", order)
			require.False(t, s3a.policyEngine.HasPolicyForBucket("a"), "%v", order)
		}
	}
}

// The mirror of a policy can be written slowly. When a newer version was mirrored
// meanwhile, that one is written again.
func TestBucketPolicyMirrorEndsWithNewestVersion(t *testing.T) {
	f := &versionsFiler{}
	s3a, mirror := newBucketCopiesTestServer(t, f)
	f.store("/buckets", olderVersion)
	loadBothCaches(t, s3a)
	older := s3a.bucketCopies.get("a")
	deliverBucketEvent(t, s3a, f.store("/buckets", newerVersion))

	for name, change := range map[string]func(){
		"at hand":     func() {},
		"not at hand": func() { s3a.rereadBucket("a", 0) },
		"dropped":     func() { s3a.bucketCopies.newest.Remove("a") },
		"deleted": func() {
			_, err := f.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/buckets", Name: "a"})
			require.NoError(t, err)
			s3a.bucketCopies.newest.Remove("a")
		},
	} {
		t.Run(name, func(t *testing.T) {
			f.store("/buckets", newerVersion)
			s3a.rereadBucket("a", 0)
			loadBothCaches(t, s3a)
			require.NoError(t, s3a.writeBucketPolicyMirror("a", older))
			change()
			s3a.settleBucketPolicyMirror("a", older)
			wrote, err := mirror.EnsureBucketPolicy(context.Background(), "a", []byte(copiesTestPolicy))
			require.NoError(t, err)
			require.True(t, wrote, "the older policy is in the IAM mirror")
		})
	}
}

// A gateway that is behind with the events of a bucket asks the filer for the Object
// Lock before it removes anything for good.
func TestObjectLockOfBucketWithEventsPending(t *testing.T) {
	f := &versionsFiler{}
	s3a, _ := newBucketCopiesTestServer(t, f)
	f.store("/buckets", newerVersion)
	loadBothCaches(t, s3a)
	tagged := f.store("/buckets", newerVersion)
	locked := proto.Clone(newerVersion).(*filer_pb.Entry)
	require.NoError(t, StoreObjectLockConfigurationInExtended(locked, &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled}))
	f.store("/buckets", locked)
	versionId := generateVersionId(true)
	f.store("/buckets/a/k"+s3_constants.VersionsFolder, &filer_pb.Entry{Name: s3a.getVersionFileName(versionId), Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
		s3_constants.ExtVersionIdKey:          []byte(versionId),
		s3_constants.ExtObjectLockModeKey:     []byte(s3_constants.RetentionModeCompliance),
		s3_constants.ExtRetentionUntilDateKey: []byte(strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)),
	}})
	deliverBucketEvent(t, s3a, tagged)
	enabled, err := s3a.isObjectLockEnabled("a")
	require.NoError(t, err)
	require.False(t, enabled, "the event of the lock has not been handled")

	f.setLookupErr(status.Error(codes.Internal, "the store is busy"))
	require.Error(t, s3a.enforceObjectLockProtections(nil, "a", "k", versionId, false))
	f.setLookupErr(nil)
	require.ErrorIs(t, s3a.enforceObjectLockProtections(nil, "a", "k", versionId, false), ErrComplianceModeActive)
}

func TestObjectLockIsNotReadForEachObject(t *testing.T) {
	f := &versionsFiler{}
	s3a, _ := newBucketCopiesTestServer(t, f)
	deliverBucketEvent(t, s3a, f.store("/buckets", newerVersion))
	for range 100 {
		enabled, err := s3a.isObjectLockEnabledOnFiler("a")
		require.NoError(t, err)
		require.False(t, enabled)
	}
	require.Less(t, f.lookups, 20)
}

// A delete that cannot read the Object Lock again right before it removes a version
// fails: the ways to delete that are left do not check the lock.
func TestVersionStaysWhenObjectLockCannotBeRead(t *testing.T) {
	for name, remove := range map[string]func(s3a *S3ApiServer, versionId string) bool{
		"null version": func(s3a *S3ApiServer, _ string) bool {
			_, code := s3a.deleteVersionedObject(httptest.NewRequest(http.MethodDelete, "/b/k", nil), "b", "k", "null", s3_constants.VersioningSuspended, nil)
			return code == s3err.ErrInternalError
		},
		"suspended": func(s3a *S3ApiServer, _ string) bool {
			return deleteSuspendedK(s3a) == s3err.ErrInternalError
		},
		"lifecycle": func(s3a *S3ApiServer, versionId string) bool {
			return lifecycleExpire(t, s3a, "k", versionId, s3_lifecycle_pb.ActionKind_NONCURRENT_DAYS) == s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER
		},
	} {
		t.Run(name, func(t *testing.T) {
			s3a, atOwner, atDefault := suspendedDeleteServer(t)
			s3a.bucketConfigCache.Remove("b")
			var versionId string
			for key, entry := range atDefault.entries {
				if strings.HasPrefix(key, "/buckets/b/k.versions/") {
					versionId = string(entry.Extended[s3_constants.ExtVersionIdKey])
				}
			}
			var reads atomic.Int32
			for _, f := range []*ambiguousPutFiler{atOwner, atDefault} {
				bucket := f.entries["/buckets/b"]
				bucket.Extended = map[string][]byte{s3_constants.ExtVersioningKey: []byte(s3_constants.VersioningSuspended)}
				require.NoError(t, StoreObjectLockConfigurationInExtended(bucket, &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled}))
				f.beforeLookup = func(key string) {
					if key != "/buckets/b" {
						s3a.bucketConfigCache.Remove("b")
					} else if reads.Add(1) > 1 {
						f.lookupErr, f.lookupFailKey = status.Error(codes.Internal, "the store is busy"), key
					}
				}
			}
			require.True(t, remove(s3a, versionId))
			require.Greater(t, reads.Load(), int32(1))
			for _, f := range []*ambiguousPutFiler{atOwner, atDefault} {
				require.Contains(t, f.entries, "/buckets/b/k")
				require.Contains(t, f.entries, "/buckets/b/k.versions/v_"+versionId)
				require.NotContains(t, f.entries, "/buckets/b/k.versions/v_null")
			}
		})
	}
}

// A lock that cannot be read is an error of the server, not a refusal.
func TestDeleteTellsFailedLockCheckFromLock(t *testing.T) {
	for _, versionId := range []string{"", "null"} {
		t.Run("version "+versionId, func(t *testing.T) {
			s3a, atOwner, atDefault := suspendedDeleteServer(t)
			remove := func() s3err.ErrorCode {
				_, code := s3a.deleteVersionedObject(httptest.NewRequest(http.MethodDelete, "/b/k", nil), "b", "k", versionId, s3_constants.VersioningSuspended, nil)
				return code
			}
			for _, f := range []*ambiguousPutFiler{atOwner, atDefault} {
				f.lookupErr, f.lookupFailKey = status.Error(codes.Internal, "the store is busy"), "/buckets/b"
				f.entries["/buckets/b/k"].Extended[s3_constants.ExtLegalHoldKey] = []byte(s3_constants.LegalHoldOn)
			}
			require.Equal(t, s3err.ErrInternalError, remove())

			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended, ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled}})
			require.Equal(t, s3err.ErrAccessDenied, remove())
		})
	}
}
