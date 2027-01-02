package filer

import (
	"bytes"
	"context"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestFilerConf(t *testing.T) {

	fc := NewFilerConf()

	conf := &filer_pb.FilerConf{Locations: []*filer_pb.FilerConf_PathConf{
		{
			LocationPrefix: "/buckets/abc",
			Collection:     "abc",
		},
		{
			LocationPrefix: "/buckets/abcd",
			Collection:     "abcd",
		},
		{
			LocationPrefix: "/buckets/",
			Replication:    "001",
		},
		{
			LocationPrefix: "/buckets",
			ReadOnly:       false,
		},
		{
			LocationPrefix: "/buckets/xxx",
			ReadOnly:       true,
		},
		{
			LocationPrefix: "/buckets/xxx/yyy",
			ReadOnly:       false,
		},
	}}
	fc.doLoadConf(conf)

	assert.Equal(t, "abc", fc.MatchStorageRule("/buckets/abc/jasdf").Collection)
	assert.Equal(t, "abcd", fc.MatchStorageRule("/buckets/abcd/jasdf").Collection)
	assert.Equal(t, "001", fc.MatchStorageRule("/buckets/abc/jasdf").Replication)

	assert.Equal(t, true, fc.MatchStorageRule("/buckets/xxx/yyy/zzz").ReadOnly)
	assert.Equal(t, false, fc.MatchStorageRule("/buckets/other").ReadOnly)

}

// The file is also written by hand. A rule that names no place is skipped, and
// the others stay in force.
func TestFilerConfSkipsARuleWithoutLocationPrefix(t *testing.T) {
	fc := NewFilerConf()
	require.NoError(t, fc.LoadFromBytes([]byte(`{"version": 2, "locations": [
		{"locationPrefix": "/buckets/a/", "collection": "a"},
		{"collection": "nowhere", "readOnly": true},
		{"locationPrefix": "", "collection": "nowhere"},
		{"locationPrefix": "/buckets/b/", "collection": "b"}
	]}`)))

	for path, collection := range map[string]string{"/buckets/a/f": "a", "/buckets/b/f": "b", "/buckets/c/f": ""} {
		rule := fc.MatchStorageRule(path)
		assert.Equal(t, collection, rule.Collection, path)
		assert.False(t, rule.ReadOnly, path)
	}
	assert.Len(t, fc.ToProto().Locations, 2)
}

func TestWormInheritance(t *testing.T) {
	fc := NewFilerConf()
	fc.doLoadConf(&filer_pb.FilerConf{
		Version: FilerConfVersion,
		Locations: []*filer_pb.FilerConf_PathConf{
			{LocationPrefix: "/buckets/b/", Worm: proto.Bool(true), Ttl: "7d"},
			{LocationPrefix: "/buckets/b/quiet/", Collection: "quiet"},
			{LocationPrefix: "/buckets/b/scratch/", Worm: proto.Bool(false)},
			{LocationPrefix: "/buckets/b/scratch/keep/", Worm: proto.Bool(true)},
		},
	})

	// a rule that says nothing about worm keeps inheriting it, along with the ttl
	rule := fc.MatchStorageRule("/buckets/b/quiet/x")
	assert.True(t, rule.GetWorm())
	assert.Equal(t, "7d", rule.Ttl)

	// an explicit false turns it off, and a deeper rule turns it back on
	assert.False(t, fc.MatchStorageRule("/buckets/b/scratch/x").GetWorm())
	assert.True(t, fc.MatchStorageRule("/buckets/b/scratch/keep/x").GetWorm())

	// paths with no rule at all are unaffected
	assert.False(t, fc.MatchStorageRule("/buckets/other/x").GetWorm())
}

func TestWormEnforcedAndIntersectsWorm(t *testing.T) {
	fc := NewFilerConf()
	fc.doLoadConf(&filer_pb.FilerConf{
		Version: FilerConfVersion,
		Locations: []*filer_pb.FilerConf_PathConf{
			{LocationPrefix: "/buckets/forever/", Worm: proto.Bool(true)},
			{LocationPrefix: "/buckets/hour/", Worm: proto.Bool(true), WormRetentionTimeSeconds: 3600},
			{LocationPrefix: "/buckets/open/deep/", Worm: proto.Bool(true)},
		},
	})
	now := time.Now()

	assert.False(t, fc.WormEnforced("/buckets/forever/x", 0), "never made write-once")
	assert.True(t, fc.WormEnforced("/buckets/forever/x", now.Add(-24*time.Hour).UnixNano()))
	assert.True(t, fc.WormEnforced("/buckets/hour/x", now.Add(-time.Minute).UnixNano()))
	assert.False(t, fc.WormEnforced("/buckets/hour/x", now.Add(-2*time.Hour).UnixNano()), "retention expired")
	assert.False(t, fc.WormEnforced("/buckets/open/x", now.UnixNano()), "no WORM rule")

	assert.True(t, fc.IntersectsWorm("/buckets/forever/sub"), "covered by a rule above")
	assert.True(t, fc.IntersectsWorm("/buckets/open"), "a rule below")
	assert.True(t, fc.IntersectsWorm("/buckets/open/"), "trailing slash")
	assert.False(t, fc.IntersectsWorm("/buckets/open/other"))
	assert.False(t, fc.IntersectsWorm("/buckets/op"), "a name prefix is not a directory prefix")

	from, found := fc.Snapshot().WormFrom("/buckets/open/deep/a/b")
	assert.True(t, found)
	assert.Equal(t, len("/buckets/open/deep/"), from)
	_, found = fc.Snapshot().WormFrom("/buckets/open/a/b")
	assert.False(t, found, "no parent can be write-once")
}

// TestWormLegacyFalseIsNotAnOverride pins that the explicit "worm": false every
// version 0 configuration carries does not read as a per-path opt-out.
func TestWormLegacyFalseIsNotAnOverride(t *testing.T) {
	const conf = `{
	  "locations": [
	    {"locationPrefix": "/buckets/b/", "worm": true},
	    {"locationPrefix": "/buckets/b/sub/", "collection": "sub", "worm": false}
	  ]
	}`

	fc := NewFilerConf()
	assert.NoError(t, fc.LoadFromBytes([]byte(conf)))
	assert.True(t, fc.MatchStorageRule("/buckets/b/sub/x").GetWorm())

	// the same file at the current version means what it says
	fc = NewFilerConf()
	assert.NoError(t, fc.LoadFromBytes([]byte(`{"version": 1,`+conf[1:])))
	assert.False(t, fc.MatchStorageRule("/buckets/b/sub/x").GetWorm())
}

func TestFsyncInheritance(t *testing.T) {
	fc := NewFilerConf()
	fc.doLoadConf(&filer_pb.FilerConf{
		Version: FilerConfVersion,
		Locations: []*filer_pb.FilerConf_PathConf{
			{LocationPrefix: "/buckets/b/", Fsync: proto.Bool(true), Ttl: "7d"},
			{LocationPrefix: "/buckets/b/quiet/", Collection: "quiet"},
			{LocationPrefix: "/buckets/b/scratch/", Fsync: proto.Bool(false)},
			{LocationPrefix: "/buckets/b/scratch/keep/", Fsync: proto.Bool(true)},
		},
	})

	// a rule that says nothing about fsync keeps inheriting it, along with the ttl
	rule := fc.MatchStorageRule("/buckets/b/quiet/x")
	assert.True(t, rule.GetFsync())
	assert.Equal(t, "7d", rule.Ttl)

	// an explicit false turns it off, and a deeper rule turns it back on
	assert.False(t, fc.MatchStorageRule("/buckets/b/scratch/x").GetFsync())
	assert.True(t, fc.MatchStorageRule("/buckets/b/scratch/keep/x").GetFsync())

	// paths with no rule at all are unaffected
	assert.False(t, fc.MatchStorageRule("/buckets/other/x").GetFsync())
}

// TestFsyncLegacyFalseIsNotAnOverride pins that the explicit "fsync": false
// every pre-version-2 configuration carries does not read as a per-path
// opt-out.
func TestFsyncLegacyFalseIsNotAnOverride(t *testing.T) {
	const conf = `{
	  "locations": [
	    {"locationPrefix": "/buckets/b/", "fsync": true},
	    {"locationPrefix": "/buckets/b/sub/", "collection": "sub", "fsync": false}
	  ]
	}`

	for _, version := range []string{"", `"version": 0,`, `"version": 1,`} {
		fc := NewFilerConf()
		assert.NoError(t, fc.LoadFromBytes([]byte(`{`+version+conf[1:])))
		assert.True(t, fc.MatchStorageRule("/buckets/b/sub/x").GetFsync(), version)
	}

	// the same file at the current version means what it says
	fc := NewFilerConf()
	assert.NoError(t, fc.LoadFromBytes([]byte(`{"version": 2,`+conf[1:])))
	assert.False(t, fc.MatchStorageRule("/buckets/b/sub/x").GetFsync())
}

// TestWormSurvivesRoundTrip guards the write side: an explicit false has to be
// stamped along with a version that says to honor it.
func TestWormSurvivesRoundTrip(t *testing.T) {
	fc := NewFilerConf()
	fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b/", Worm: proto.Bool(true)})
	fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b/sub/", Worm: proto.Bool(false)})
	fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b/other/", Ttl: "7d"})

	var buf bytes.Buffer
	assert.NoError(t, fc.ToText(&buf))

	reloaded := NewFilerConf()
	assert.NoError(t, reloaded.LoadFromBytes(buf.Bytes()))
	assert.False(t, reloaded.MatchStorageRule("/buckets/b/sub/x").GetWorm())
	assert.True(t, reloaded.MatchStorageRule("/buckets/b/other/x").GetWorm())
}

// TestFsyncSurvivesRoundTrip guards the write side: an explicit false has to be
// stamped along with a version that says to honor it.
func TestFsyncSurvivesRoundTrip(t *testing.T) {
	fc := NewFilerConf()
	fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b/", Fsync: proto.Bool(true)})
	fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b/sub/", Fsync: proto.Bool(false)})
	fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b/other/", Ttl: "7d"})

	var buf bytes.Buffer
	assert.NoError(t, fc.ToText(&buf))

	reloaded := NewFilerConf()
	assert.NoError(t, reloaded.LoadFromBytes(buf.Bytes()))
	assert.False(t, reloaded.MatchStorageRule("/buckets/b/sub/x").GetFsync())
	assert.True(t, reloaded.MatchStorageRule("/buckets/b/other/x").GetFsync())
}

// An earlier version refuses the whole file for a field that it does not know, so
// a rule names only what it sets.
func TestFilerConfNamesOnlyTheFieldsThatAreSet(t *testing.T) {
	fc := NewFilerConf()
	assert.NoError(t, fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b/", Collection: "b", Worm: proto.Bool(false)}))

	var buf bytes.Buffer
	assert.NoError(t, fc.ToText(&buf))
	assert.JSONEq(t, `{"version": 2, "locations": [{"locationPrefix": "/buckets/b/", "collection": "b", "worm": false}]}`, buf.String())
}

// TestClonePathConf verifies that ClonePathConf copies all exported fields.
// Uses reflection to automatically detect new fields added to the protobuf,
// ensuring the test fails if ClonePathConf is not updated for new fields.
func TestClonePathConf(t *testing.T) {
	// Create a fully-populated PathConf with non-zero values for all fields
	src := &filer_pb.FilerConf_PathConf{
		LocationPrefix:           "/test/path",
		Collection:               "test_collection",
		Replication:              "001",
		Ttl:                      "7d",
		DiskType:                 "ssd",
		Fsync:                    proto.Bool(true),
		VolumeGrowthCount:        5,
		ReadOnly:                 true,
		MaxFileNameLength:        255,
		DataCenter:               "dc1",
		Rack:                     "rack1",
		DataNode:                 "node1",
		DisableChunkDeletion:     true,
		Worm:                     proto.Bool(true),
		WormGracePeriodSeconds:   3600,
		WormRetentionTimeSeconds: 86400,
		FilerCopies:              proto.Uint32(2),
		ReadOnlyLocked:           true,
	}

	clone := ClonePathConf(src)

	// Verify it's a different object
	assert.NotSame(t, src, clone, "ClonePathConf should return a new object, not the same pointer")

	// Use reflection to compare all exported fields
	// This will automatically catch any new fields added to the protobuf
	srcVal := reflect.ValueOf(src).Elem()
	cloneVal := reflect.ValueOf(clone).Elem()
	srcType := srcVal.Type()

	for i := 0; i < srcType.NumField(); i++ {
		field := srcType.Field(i)

		// Skip unexported fields (protobuf internal fields like sizeCache, unknownFields)
		if !field.IsExported() {
			continue
		}

		srcField := srcVal.Field(i)
		cloneField := cloneVal.Field(i)

		// Compare field values
		if !reflect.DeepEqual(srcField.Interface(), cloneField.Interface()) {
			t.Errorf("Field %s not copied correctly: src=%v, clone=%v",
				field.Name, srcField.Interface(), cloneField.Interface())
		}
	}

	// Additionally verify that all exported fields in src are non-zero
	// This ensures we're testing with fully populated data
	for i := 0; i < srcType.NumField(); i++ {
		field := srcType.Field(i)
		if !field.IsExported() {
			continue
		}

		srcField := srcVal.Field(i)
		if srcField.IsZero() {
			t.Errorf("Test setup error: field %s has zero value, update test to set a non-zero value", field.Name)
		}
	}

	// Verify mutation of clone doesn't affect source
	clone.Collection = "modified"
	clone.ReadOnly = false
	*clone.Fsync = false
	*clone.Worm = false
	assert.Equal(t, "test_collection", src.Collection, "Modifying clone should not affect source Collection")
	assert.Equal(t, true, src.ReadOnly, "Modifying clone should not affect source ReadOnly")
	assert.Equal(t, true, src.GetFsync(), "Modifying clone should not affect source Fsync")
	assert.Equal(t, true, src.GetWorm(), "Modifying clone should not affect source Worm")
}

func TestClonePathConfNil(t *testing.T) {
	clone := ClonePathConf(nil)
	assert.NotNil(t, clone, "ClonePathConf(nil) should return a non-nil empty PathConf")
	assert.Equal(t, "", clone.LocationPrefix, "ClonePathConf(nil) should return empty PathConf")
}

func TestApplyBucketQuotaReadOnly(t *testing.T) {
	const prefix = "/buckets/b/"

	// over quota: flips to read-only
	fc := NewFilerConf()
	readOnly, changed := fc.ApplyBucketQuotaReadOnly(prefix, 150, 100)
	assert.True(t, changed)
	assert.True(t, readOnly)
	assert.True(t, fc.MatchStorageRule(prefix).ReadOnly)

	// still over quota: no change
	_, changed = fc.ApplyBucketQuotaReadOnly(prefix, 150, 100)
	assert.False(t, changed)

	// back under quota: flips to writable
	readOnly, changed = fc.ApplyBucketQuotaReadOnly(prefix, 50, 100)
	assert.True(t, changed)
	assert.False(t, readOnly)
	assert.False(t, fc.MatchStorageRule(prefix).ReadOnly)

	// quota disabled leaves the flag untouched, so manual locks survive
	fc = NewFilerConf()
	fc.ApplyBucketQuotaReadOnly(prefix, 150, 100)
	readOnly, changed = fc.ApplyBucketQuotaReadOnly(prefix, 150, -1)
	assert.False(t, changed)
	assert.True(t, readOnly)

	// under quota and not read-only: no rule churn
	fc = NewFilerConf()
	_, changed = fc.ApplyBucketQuotaReadOnly(prefix, 50, 100)
	assert.False(t, changed)
}

func TestClearReadOnly(t *testing.T) {
	const prefix = "/buckets/b/"

	fc := NewFilerConf()
	assert.False(t, fc.ClearReadOnly(prefix), "no rule to clear")

	// locked by quota enforcement, then quota removed: still clearable
	fc.ApplyBucketQuotaReadOnly(prefix, 150, 100)
	assert.True(t, fc.ClearReadOnly(prefix))
	assert.False(t, fc.MatchStorageRule(prefix).ReadOnly)
	assert.False(t, fc.ClearReadOnly(prefix), "already writable")

	// clearing the flag keeps the rule's other settings
	fc = NewFilerConf()
	fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: prefix, Ttl: "7d", ReadOnly: true})
	assert.True(t, fc.ClearReadOnly(prefix))
	rule := fc.MatchStorageRule(prefix)
	assert.False(t, rule.ReadOnly)
	assert.Equal(t, "7d", rule.Ttl)
}

// What an operator has locked, at the bucket or above it, no quota opens.
func TestQuotaKeepsLockOfOperator(t *testing.T) {
	const prefix = "/buckets/b/"
	for _, locked := range []string{prefix, "/buckets/"} {
		fc := NewFilerConf()
		assert.NoError(t, fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: locked, ReadOnly: true, ReadOnlyLocked: true}))
		for _, quota := range []float64{100, 1000, 0, -100} {
			readOnly, changed := fc.ApplyBucketQuotaReadOnly(prefix, 150, quota)
			assert.True(t, readOnly)
			assert.False(t, changed)
		}
		assert.False(t, fc.ClearReadOnly(prefix))
		assert.True(t, fc.MatchStorageRule(prefix).ReadOnly)
	}
}

// fakeFilerConfClient is a minimal in-memory filer_pb.SeaweedFilerClient that
// only supports the single-file round trip ReadInsideFiler/SaveInsideFiler
// need: lookup, create-if-absent, update. Embedding the interface satisfies
// the rest of it; calling any other method panics on the nil embedded value.
type fakeFilerConfClient struct {
	filer_pb.SeaweedFilerClient

	mu          sync.Mutex
	entries     map[string]*filer_pb.Entry // key: dir+"/"+name
	updateCalls int
	beforeWrite func() // runs once, as the next write arrives
}

func newFakeFilerConfClient() *fakeFilerConfClient {
	return &fakeFilerConfClient{entries: make(map[string]*filer_pb.Entry)}
}

func (c *fakeFilerConfClient) key(dir, name string) string { return dir + "/" + name }

func (c *fakeFilerConfClient) LookupDirectoryEntry(_ context.Context, in *filer_pb.LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[c.key(in.Directory, in.Name)]
	if !ok {
		return nil, filer_pb.ErrNotFound
	}
	// A real gRPC round trip always hands back an independent copy (proto
	// marshal/unmarshal), so mutating what the caller gets back (as
	// saveFilerConfConditionally does before re-sending it) must not affect
	// what conditionHoldsLocked below compares against.
	return &filer_pb.LookupDirectoryEntryResponse{Entry: cloneFakeEntry(e)}, nil
}

func cloneFakeEntry(e *filer_pb.Entry) *filer_pb.Entry {
	if e == nil {
		return nil
	}
	// proto.Clone rather than a struct copy: filer_pb.Entry embeds
	// protoimpl.MessageState (a sync.Mutex), which a plain `*e` copy would
	// duplicate by value — exactly what go vet's copylocks check flags.
	return proto.Clone(e).(*filer_pb.Entry)
}

func (c *fakeFilerConfClient) runBeforeWrite() {
	if run := c.beforeWrite; run != nil {
		c.beforeWrite = nil
		run()
	}
}

func (c *fakeFilerConfClient) CreateEntry(_ context.Context, in *filer_pb.CreateEntryRequest, _ ...grpc.CallOption) (*filer_pb.CreateEntryResponse, error) {
	c.runBeforeWrite()
	c.mu.Lock()
	defer c.mu.Unlock()
	key := c.key(in.Directory, in.Entry.Name)
	if !conditionHoldsLocked(in.Condition, c.entries[key]) {
		return &filer_pb.CreateEntryResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
	}
	c.entries[key] = in.Entry
	return &filer_pb.CreateEntryResponse{}, nil
}

func (c *fakeFilerConfClient) UpdateEntry(_ context.Context, in *filer_pb.UpdateEntryRequest, _ ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	c.runBeforeWrite()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.updateCalls++
	key := c.key(in.Directory, in.Entry.Name)
	if c.entries[key] == nil {
		return nil, status.Error(codes.NotFound, "not found")
	}
	if !conditionHoldsLocked(in.Condition, c.entries[key]) {
		return nil, status.Error(codes.FailedPrecondition, "precondition failed")
	}
	c.entries[key] = in.Entry
	return &filer_pb.UpdateEntryResponse{}, nil
}

// conditionHoldsLocked is a minimal stand-in for the filer server's
// writeConditionSatisfied (weed/server/filer_grpc_server_condition.go),
// covering just the clause kinds that this package's conditional saves use, so tests
// can exercise the CAS path without a real filer server.
func conditionHoldsLocked(cond *filer_pb.WriteCondition, current *filer_pb.Entry) bool {
	if cond == nil {
		return true
	}
	for _, clause := range cond.Clauses {
		switch clause.Kind {
		case filer_pb.WriteCondition_IF_NOT_EXISTS:
			if current != nil {
				return false
			}
		case filer_pb.WriteCondition_IF_ENTRY_EQUAL:
			if !proto.Equal(current, clause.ExpectedEntry) {
				return false
			}
		case filer_pb.WriteCondition_IF_ETAG_MATCH:
			if current == nil {
				return false
			}
			stored := string(current.Extended[s3_constants.ExtETagKey])
			if stored == "" {
				stored = ETag(current)
			}
			matched := false
			for _, want := range clause.Etags {
				if want == stored {
					matched = true
					break
				}
			}
			if !matched {
				return false
			}
		}
	}
	return true
}

// putFilerConf seeds the fake client's filer.conf with the given rules.
func putFilerConf(t *testing.T, client *fakeFilerConfClient, rules ...*filer_pb.FilerConf_PathConf) {
	t.Helper()
	fc := NewFilerConf()
	for _, r := range rules {
		require.NoError(t, fc.SetLocationConf(r))
	}
	var buf bytes.Buffer
	require.NoError(t, fc.ToText(&buf))
	client.entries[client.key(DirectoryEtcSeaweedFS, FilerConfName)] = &filer_pb.Entry{
		Name:       FilerConfName,
		Content:    buf.Bytes(),
		Attributes: &filer_pb.FuseAttributes{},
	}
}

// readFilerConfText returns the current filer.conf content stored in the fake
// client, or "" if none exists yet.
func readFilerConfText(client *fakeFilerConfClient) string {
	e, ok := client.entries[client.key(DirectoryEtcSeaweedFS, FilerConfName)]
	if !ok {
		return ""
	}
	return string(e.Content)
}

func TestClearBucketLifecycleDayTTLs_NoFilerConf(t *testing.T) {
	client := newFakeFilerConfClient()

	require.NoError(t, ClearBucketLifecycleDayTTLs(context.Background(), client, "/buckets", "mybucket", "mybucket"))
	assert.Empty(t, readFilerConfText(client))
}

func TestClearBucketLifecycleDayTTLs_NoMatchingRule(t *testing.T) {
	client := newFakeFilerConfClient()
	putFilerConf(t, client, &filer_pb.FilerConf_PathConf{
		LocationPrefix: "/buckets/other/",
		Collection:     "other",
		Ttl:            "7d",
	})

	require.NoError(t, ClearBucketLifecycleDayTTLs(context.Background(), client, "/buckets", "mybucket", "mybucket"))
	assert.Contains(t, readFilerConfText(client), "other")
}

func TestClearBucketLifecycleDayTTLs_RemovesDayTTLUnderBucket(t *testing.T) {
	client := newFakeFilerConfClient()
	putFilerConf(t, client, &filer_pb.FilerConf_PathConf{
		LocationPrefix: "/buckets/mybucket/",
		Collection:     "mybucket",
		Ttl:            "7d",
	})

	require.NoError(t, ClearBucketLifecycleDayTTLs(context.Background(), client, "/buckets", "mybucket", "mybucket"))

	reloaded := NewFilerConf()
	require.NoError(t, reloaded.LoadFromBytes([]byte(readFilerConfText(client))))
	_, found := reloaded.GetLocationConf("/buckets/mybucket/")
	assert.False(t, found, "day-TTL rule should have been removed")
}

func TestClearBucketLifecycleDayTTLs_KeepsNonDayTTL(t *testing.T) {
	client := newFakeFilerConfClient()
	putFilerConf(t, client, &filer_pb.FilerConf_PathConf{
		LocationPrefix: "/buckets/mybucket/",
		Collection:     "mybucket",
		Ttl:            "7m", // minutes, not days: not a legacy lifecycle TTL rule
	})

	require.NoError(t, ClearBucketLifecycleDayTTLs(context.Background(), client, "/buckets", "mybucket", "mybucket"))

	reloaded := NewFilerConf()
	require.NoError(t, reloaded.LoadFromBytes([]byte(readFilerConfText(client))))
	_, found := reloaded.GetLocationConf("/buckets/mybucket/")
	assert.True(t, found, "non-day TTL rule should be left alone")
}

func TestClearBucketLifecycleDayTTLs_KeepsOperatorSettingsAndClearsOnlyTheTTL(t *testing.T) {
	// The removed add path merged its TTL onto whatever already sat at the
	// prefix, so a rule carrying operator settings must survive with only its
	// TTL retired - deleting it outright would drop the disk type and the
	// read-only flag with it.
	client := newFakeFilerConfClient()
	putFilerConf(t, client, &filer_pb.FilerConf_PathConf{
		LocationPrefix: "/buckets/mybucket/logs/",
		Collection:     "mybucket",
		Ttl:            "30d",
		DiskType:       "hdd",
		ReadOnly:       true,
	})

	require.NoError(t, ClearBucketLifecycleDayTTLs(context.Background(), client, "/buckets", "mybucket", "mybucket"))

	reloaded := NewFilerConf()
	require.NoError(t, reloaded.LoadFromBytes([]byte(readFilerConfText(client))))
	rule, found := reloaded.GetLocationConf("/buckets/mybucket/logs/")
	require.True(t, found, "a rule carrying operator settings must not be deleted")
	assert.Equal(t, "", rule.Ttl, "the legacy day TTL should be gone")
	assert.Equal(t, "hdd", rule.DiskType, "the operator's disk type must survive")
	assert.True(t, rule.ReadOnly, "the operator's read-only flag must survive")
}

func TestClearBucketLifecycleDayTTLs_KeepsWormSettings(t *testing.T) {
	worm := true
	client := newFakeFilerConfClient()
	putFilerConf(t, client, &filer_pb.FilerConf_PathConf{
		LocationPrefix:           "/buckets/mybucket/locked/",
		Collection:               "mybucket",
		Ttl:                      "7d",
		Worm:                     &worm,
		WormRetentionTimeSeconds: 3600,
	})

	require.NoError(t, ClearBucketLifecycleDayTTLs(context.Background(), client, "/buckets", "mybucket", "mybucket"))

	reloaded := NewFilerConf()
	require.NoError(t, reloaded.LoadFromBytes([]byte(readFilerConfText(client))))
	rule, found := reloaded.GetLocationConf("/buckets/mybucket/locked/")
	require.True(t, found, "a WORM rule must not be deleted to retire a TTL")
	assert.Equal(t, "", rule.Ttl)
	assert.True(t, rule.GetWorm())
	assert.Equal(t, uint64(3600), rule.WormRetentionTimeSeconds)
}

func TestClearBucketLifecycleDayTTLs_KeepsOtherBucketsAndCollections(t *testing.T) {
	client := newFakeFilerConfClient()
	putFilerConf(t, client,
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mybucket/", Collection: "mybucket", Ttl: "7d"},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/other/", Collection: "other", Ttl: "7d"},
		// nested under the target bucket's path but tagged to a different
		// collection (e.g. a filer-group-prefixed name): must not be swept up
		// by this bucket's cleanup, since GetCollectionTtls filters by collection.
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mybucket/nested/", Collection: "group_mybucket", Ttl: "7d"},
	)

	require.NoError(t, ClearBucketLifecycleDayTTLs(context.Background(), client, "/buckets", "mybucket", "mybucket"))

	reloaded := NewFilerConf()
	require.NoError(t, reloaded.LoadFromBytes([]byte(readFilerConfText(client))))
	_, found := reloaded.GetLocationConf("/buckets/mybucket/")
	assert.False(t, found, "the target bucket's day-TTL rule should be gone")

	text := readFilerConfText(client)
	assert.Contains(t, text, "other")
	assert.Contains(t, text, "group_mybucket")
}

// A filer.conf that carries no MD5, inline or in chunks as a mount writes it,
// is rewritten by a writer that stamps none either, within the same second.
func TestSaveFilerConfConditionally_RejectsUpdateModifiedConcurrently(t *testing.T) {
	for name, rewrite := range map[string]func(e *filer_pb.Entry){
		"inline": func(e *filer_pb.Entry) { e.Content = []byte(`{"locations":[{"locationPrefix":"/buckets/b/"}]}`) },
		"chunks": func(e *filer_pb.Entry) {
			e.Content = nil
			e.Chunks = []*filer_pb.FileChunk{{FileId: "3,02", Size: 9, ETag: "zjvRnyRh+nfz7D9S4xGl1w=="}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			client := newFakeFilerConfClient()
			putFilerConf(t, client, &filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/a/", Collection: "a", Ttl: "7d"})
			stored := client.entries[client.key(DirectoryEtcSeaweedFS, FilerConfName)]
			if name == "chunks" {
				stored.Content = nil
				stored.Chunks = []*filer_pb.FileChunk{{FileId: "3,01", Size: 9, ETag: "XUFAKrxLKna5cZ2REBfFkg=="}}
			}
			snap := &filerConfSnapshot{fc: NewFilerConf(), entry: cloneFakeEntry(stored)}
			require.Empty(t, snap.entry.Attributes.Md5)

			rewrite(stored)

			require.NoError(t, snap.fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mine/", Collection: "mine"}))
			err := saveFilerConfConditionally(context.Background(), client, snap)
			assert.Error(t, err, "expected a concurrent modification to fail the conditional write")
			assert.NotContains(t, readFilerConfText(client), "/buckets/mine/")
		})
	}
}

// TestSaveFilerConfConditionally_ExactContentCheckRejectsConcurrentModification
// exercises the primary path: once an entry has been written through this
// function (so it carries a content Md5), a later write with a stale
// snapshot is rejected by the exact IF_ETAG_MATCH check even when the
// concurrent writer happened to leave mtime unchanged — something a
// mtime-only precondition would have missed.
func TestSaveFilerConfConditionally_ExactContentCheckRejectsConcurrentModification(t *testing.T) {
	client := newFakeFilerConfClient()
	putFilerConf(t, client, &filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/a/", Collection: "a", Ttl: "7d"})

	// First write through saveFilerConfConditionally stamps Md5, moving
	// subsequent reads onto the exact-content check.
	snap, err := readFilerConfSnapshot(context.Background(), client, nil)
	require.NoError(t, err)
	require.NoError(t, saveFilerConfConditionally(context.Background(), client, snap))

	snap2, err := readFilerConfSnapshot(context.Background(), client, nil)
	require.NoError(t, err)
	require.NotEmpty(t, snap2.entry.Attributes.Md5, "expected Md5 to have been stamped by the prior write")

	// A concurrent writer goes through SaveInsideFiler, the path every
	// other filer.conf writer uses. It lands in the same wall-clock second,
	// so only the content hash can catch it.
	concurrentFc := NewFilerConf()
	require.NoError(t, concurrentFc.LoadFromBytes([]byte(readFilerConfText(client))))
	require.NoError(t, concurrentFc.SetLocationConf(&filer_pb.FilerConf_PathConf{
		LocationPrefix: "/buckets/other/", Collection: "other", Ttl: "3d",
	}))
	var buf bytes.Buffer
	require.NoError(t, concurrentFc.ToText(&buf))
	require.NoError(t, SaveInsideFiler(context.Background(), client, DirectoryEtcSeaweedFS, FilerConfName, buf.Bytes()))
	client.entries[client.key(DirectoryEtcSeaweedFS, FilerConfName)].Attributes.Mtime = snap2.entry.Attributes.Mtime

	require.NoError(t, snap2.fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/mine/", Collection: "mine"}))
	err = saveFilerConfConditionally(context.Background(), client, snap2)
	assert.Error(t, err, "expected the exact-content check to reject a write whose baseline content hash no longer matches")
	assert.Contains(t, readFilerConfText(client), "/buckets/other/", "the concurrent writer's content must survive")
}

func TestSaveFilerConfConditionally_RejectsCreateWhenCreatedConcurrently(t *testing.T) {
	client := newFakeFilerConfClient()

	snap, err := readFilerConfSnapshot(context.Background(), client, nil)
	require.NoError(t, err)
	require.Nil(t, snap.entry, "filer.conf should not exist yet")

	// Someone else creates filer.conf after our read but before our write.
	putFilerConf(t, client, &filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b/", Collection: "b", Ttl: "3d"})

	err = saveFilerConfConditionally(context.Background(), client, snap)
	assert.Error(t, err, "expected a concurrent create to fail the conditional write")
	assert.Contains(t, readFilerConfText(client), "/buckets/b/", "the concurrent writer's content must survive")
}

// filer.conf written through a mount, WebDAV or SFTP is held in chunks; the
// conditional save must drop them with the content it writes, or the filer's
// HTTP GET and SFTP keep serving the old rules the filer no longer enforces.
func TestSaveFilerConfConditionally_DropsChunks(t *testing.T) {
	client := newFakeFilerConfClient()
	putFilerConf(t, client, &filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/a/", Collection: "a", Ttl: "7d"})
	key := client.key(DirectoryEtcSeaweedFS, FilerConfName)
	client.entries[key].Chunks = []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 2 << 20}}
	client.entries[key].Attributes.FileSize = 2 << 20

	snap, err := readFilerConfSnapshot(context.Background(), client, nil)
	require.NoError(t, err)
	require.NoError(t, saveFilerConfConditionally(context.Background(), client, snap))

	stored := client.entries[key]
	assert.Empty(t, stored.GetChunks())
	assert.Equal(t, uint64(len(stored.Content)), FileSize(stored))
}

func TestSaveFilerConfConditionally_DefaultsMissingAttributes(t *testing.T) {
	client := newFakeFilerConfClient()
	putFilerConf(t, client, &filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/a/", Collection: "a"})
	key := client.key(DirectoryEtcSeaweedFS, FilerConfName)
	client.entries[key].Attributes = nil

	snap, err := readFilerConfSnapshot(context.Background(), client, nil)
	require.NoError(t, err)
	require.NoError(t, saveFilerConfConditionally(context.Background(), client, snap))

	assert.Equal(t, uint32(0644), client.entries[key].GetAttributes().GetFileMode())
}

// Somebody else saves a rule between the read and the save of filer.conf: both
// changes must be in the file.
func TestUpdateFilerConf_KeepsRuleSavedMeanwhile(t *testing.T) {
	ctx := context.Background()
	addRule := func(fc *FilerConf, prefix string) {
		require.NoError(t, fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: prefix, Collection: "c"}))
	}
	for _, tc := range []struct {
		name   string
		rules  []*filer_pb.FilerConf_PathConf
		change func(client *fakeFilerConfClient) error
		want   []string
	}{
		{
			name:  "add a rule",
			rules: []*filer_pb.FilerConf_PathConf{{LocationPrefix: "/old/", Ttl: "7d"}},
			change: func(client *fakeFilerConfClient) error {
				return UpdateFilerConf(ctx, client, nil, func(fc *FilerConf) (bool, error) {
					addRule(fc, "/mine/")
					return true, nil
				})
			},
			want: []string{"/meanwhile/", "/mine/", "/old/"},
		},
		{
			name: "add the first rule",
			change: func(client *fakeFilerConfClient) error {
				return UpdateFilerConf(ctx, client, nil, func(fc *FilerConf) (bool, error) {
					addRule(fc, "/mine/")
					return true, nil
				})
			},
			want: []string{"/meanwhile/", "/mine/"},
		},
		{
			name:  "clear a bucket's read-only flag",
			rules: []*filer_pb.FilerConf_PathConf{{LocationPrefix: "/buckets/b/", ReadOnly: true}},
			change: func(client *fakeFilerConfClient) error {
				changed, err := ClearBucketReadOnly(ctx, client, "/buckets", "b")
				assert.True(t, changed)
				return err
			},
			want: []string{"/buckets/b/", "/meanwhile/"},
		},
		{
			name:  "drop a bucket's day TTL",
			rules: []*filer_pb.FilerConf_PathConf{{LocationPrefix: "/buckets/b/logs/", Collection: "b", Ttl: "7d"}},
			change: func(client *fakeFilerConfClient) error {
				return ClearBucketLifecycleDayTTLs(ctx, client, "/buckets", "b", "b")
			},
			want: []string{"/meanwhile/"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newFakeFilerConfClient()
			if tc.rules != nil {
				putFilerConf(t, client, tc.rules...)
			}
			stored := func() *FilerConf {
				fc := NewFilerConf()
				if text := readFilerConfText(client); text != "" {
					require.NoError(t, fc.LoadFromBytes([]byte(text)))
				}
				return fc
			}
			client.beforeWrite = func() {
				fc := stored()
				addRule(fc, "/meanwhile/")
				var buf bytes.Buffer
				require.NoError(t, fc.ToText(&buf))
				require.NoError(t, SaveInsideFiler(ctx, client, DirectoryEtcSeaweedFS, FilerConfName, buf.Bytes()))
			}

			require.NoError(t, tc.change(client))
			var prefixes []string
			for _, rule := range stored().ToProto().Locations {
				prefixes = append(prefixes, rule.LocationPrefix)
				assert.False(t, rule.ReadOnly)
			}
			assert.Equal(t, tc.want, prefixes)
		})
	}
}

// Somebody else deletes filer.conf between the read and the save: the file is
// created with the new rule, and the deleted ones do not come back.
func TestUpdateFilerConf_StartsOverFromADeletedConf(t *testing.T) {
	client := newFakeFilerConfClient()
	putFilerConf(t, client, &filer_pb.FilerConf_PathConf{LocationPrefix: "/old/", Ttl: "7d"})
	client.beforeWrite = func() { delete(client.entries, client.key(DirectoryEtcSeaweedFS, FilerConfName)) }

	require.NoError(t, UpdateFilerConf(context.Background(), client, nil, func(fc *FilerConf) (bool, error) {
		return true, fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/mine/", Collection: "c"})
	}))
	assert.Contains(t, readFilerConfText(client), "/mine/")
	assert.NotContains(t, readFilerConfText(client), "/old/")
}

// A mount that resizes filer.conf without writing it leaves an S3 ETag, and the
// filer compares that one ahead of the MD5. It must neither fail every save nor
// outlive the next one, whether or not somebody stamped an MD5 since.
func TestUpdateFilerConf_SavesAResizedConf(t *testing.T) {
	for _, md5 := range [][]byte{nil, []byte("stamped since")} {
		client := newFakeFilerConfClient()
		putFilerConf(t, client)
		key := client.key(DirectoryEtcSeaweedFS, FilerConfName)
		client.entries[key].Attributes.Md5 = md5
		client.entries[key].Extended = map[string][]byte{s3_constants.ExtETagKey: []byte("resized-1"), "user.note": []byte("kept")}

		for _, prefix := range []string{"/a/", "/b/"} {
			require.NoError(t, UpdateFilerConf(context.Background(), client, nil, func(fc *FilerConf) (bool, error) {
				return true, fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: prefix, Collection: "c"})
			}))
			assert.Contains(t, readFilerConfText(client), prefix)
			assert.Equal(t, map[string][]byte{"user.note": []byte("kept")}, client.entries[key].Extended)
		}
	}
}

// otherCopyFilerConfClient stands for a filer whose own copy of filer.conf is
// not the one that conditional writes are checked against.
type otherCopyFilerConfClient struct{ *fakeFilerConfClient }

func (c otherCopyFilerConfClient) UpdateEntry(context.Context, *filer_pb.UpdateEntryRequest, ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	c.updateCalls++
	return nil, status.Error(codes.FailedPrecondition, "precondition failed")
}

func TestUpdateFilerConf_GivesUp(t *testing.T) {
	addRule := func(fc *FilerConf) (bool, error) {
		return true, fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/mine/", Collection: "c"})
	}
	synctest.Test(t, func(t *testing.T) {
		client := otherCopyFilerConfClient{newFakeFilerConfClient()}
		putFilerConf(t, client.fakeFilerConfClient, &filer_pb.FilerConf_PathConf{LocationPrefix: "/old/", Ttl: "7d"})

		err := UpdateFilerConf(t.Context(), client, nil, addRule)
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.ErrorContains(t, err, "the filers hold different copies")
		assert.Equal(t, filerConfSaveAttempts, client.updateCalls)

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		assert.ErrorIs(t, UpdateFilerConf(ctx, client, nil, addRule), context.DeadlineExceeded)
		assert.Equal(t, time.Second, time.Since(start), "a cancelled caller must not wait for the other attempts")
	})
}

// A script that applies the same rule again must not write a metadata event.
func TestUpdateFilerConf_SkipsUnchangedConf(t *testing.T) {
	client := newFakeFilerConfClient()
	for range 2 {
		require.NoError(t, UpdateFilerConf(context.Background(), client, nil, func(fc *FilerConf) (bool, error) {
			return true, fc.AddLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/mine/", Collection: "c"})
		}))
	}
	assert.Contains(t, readFilerConfText(client), "/mine/")
	assert.Equal(t, 0, client.updateCalls, "the first save creates the file, the second has nothing to write")
}

// Without a way to read the chunks, a rule added to a filer.conf held only in
// chunks would replace all the rules in them.
func TestUpdateFilerConf_RefusesChunkOnlyFilerConf(t *testing.T) {
	client := newFakeFilerConfClient()
	key := client.key(DirectoryEtcSeaweedFS, FilerConfName)
	client.entries[key] = &filer_pb.Entry{
		Name:       FilerConfName,
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 2 << 20}},
		Attributes: &filer_pb.FuseAttributes{FileSize: 2 << 20},
	}

	err := UpdateFilerConf(context.Background(), client, nil, func(fc *FilerConf) (bool, error) {
		return true, fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/mine/", Collection: "c"})
	})
	assert.ErrorIs(t, err, ErrDataInChunks)
	assert.Equal(t, 0, client.updateCalls)
}

// Clearing a bucket's day TTLs leaves a filer.conf held only in chunks alone:
// the conditional save drops chunks, and with them every rule the filer
// enforces from them.
func TestClearBucketLifecycleDayTTLs_LeavesChunkOnlyFilerConf(t *testing.T) {
	client := newFakeFilerConfClient()
	key := client.key(DirectoryEtcSeaweedFS, FilerConfName)
	chunk := &filer_pb.FileChunk{FileId: "3,01637037d6", Size: 2 << 20}
	client.entries[key] = &filer_pb.Entry{
		Name:       FilerConfName,
		Chunks:     []*filer_pb.FileChunk{chunk},
		Attributes: &filer_pb.FuseAttributes{FileSize: 2 << 20},
	}

	require.NoError(t, ClearBucketLifecycleDayTTLs(context.Background(), client, "/buckets", "a", "a"))
	assert.Equal(t, 0, client.updateCalls)
	assert.Equal(t, []*filer_pb.FileChunk{chunk}, client.entries[key].GetChunks())
}

type failLookupFilerConfClient struct {
	*fakeFilerConfClient
	failKey string
}

func (c failLookupFilerConfClient) LookupDirectoryEntry(ctx context.Context, in *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if c.key(in.Directory, in.Name) == c.failKey {
		return nil, status.Error(codes.Unavailable, "unavailable")
	}
	return c.fakeFilerConfClient.LookupDirectoryEntry(ctx, in, opts...)
}

func TestClearReadOnlyWithoutQuota_UnlocksPastAFailedBucket(t *testing.T) {
	fake := newFakeFilerConfClient()
	putFilerConf(t, fake,
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/a/", ReadOnly: true},
		&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b/", ReadOnly: true},
	)
	fake.entries[fake.key("/buckets", "a")] = &filer_pb.Entry{Name: "a", IsDirectory: true}
	fake.entries[fake.key("/buckets", "b")] = &filer_pb.Entry{Name: "b", IsDirectory: true}
	client := failLookupFilerConfClient{fakeFilerConfClient: fake, failKey: fake.key("/buckets", "a")}

	cleared, err := ClearReadOnlyWithoutQuota(context.Background(), client, "/buckets", []string{"a", "b"})
	assert.ErrorContains(t, err, "read the quota of bucket a")
	assert.Equal(t, []string{"b"}, cleared)
	fc := NewFilerConf()
	require.NoError(t, fc.LoadFromBytes([]byte(readFilerConfText(fake))))
	assert.True(t, fc.MatchStorageRule("/buckets/a/").ReadOnly)
	assert.False(t, fc.MatchStorageRule("/buckets/b/").ReadOnly)
}

func TestFilerCopiesInheritance(t *testing.T) {
	fc := NewFilerConf()
	fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b/", FilerCopies: proto.Uint32(2)})
	fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b/inherits/", Ttl: "1d"})
	fc.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b/tmp/", FilerCopies: proto.Uint32(0)})
	assert.Nil(t, fc.MatchStorageRule("/buckets/other/x").FilerCopies)
	assert.Equal(t, uint32(2), fc.MatchStorageRule("/buckets/b/x").GetFilerCopies())
	assert.Equal(t, uint32(2), fc.MatchStorageRule("/buckets/b/inherits/x").GetFilerCopies())
	none := fc.MatchStorageRule("/buckets/b/tmp/x").FilerCopies
	assert.NotNil(t, none)
	assert.Zero(t, *none)
}
