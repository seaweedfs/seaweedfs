package s3api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_lifecycle_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle"
	"github.com/seaweedfs/seaweedfs/weed/security"
	stats_collect "github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestComputeEntryIdentity_BasicFields(t *testing.T) {
	entry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 1700000000, MtimeNs: 123, FileSize: 4096},
		Chunks: []*filer_pb.FileChunk{
			{FileId: "1,abc"},
			{FileId: "1,def"},
		},
	}
	id := computeEntryIdentity(entry)
	want := int64(1700000000)*int64(1e9) + int64(123)
	if id.MtimeNs != want {
		t.Fatalf("MtimeNs want %d, got %d", want, id.MtimeNs)
	}
	if id.Size != 4096 {
		t.Fatalf("Size want 4096, got %d", id.Size)
	}
	if id.HeadFid != "1,abc" {
		t.Fatalf("HeadFid want 1,abc, got %s", id.HeadFid)
	}
}

func TestComputeEntryIdentity_NilSafeMissingChunks(t *testing.T) {
	if got := computeEntryIdentity(nil); got != nil {
		t.Fatalf("nil entry should return nil, got %v", got)
	}
	id := computeEntryIdentity(&filer_pb.Entry{})
	if id == nil {
		t.Fatalf("entry with nil Attributes should still produce identity")
	}
	if id.HeadFid != "" {
		t.Fatalf("missing chunks should yield empty HeadFid, got %s", id.HeadFid)
	}
}

func TestHashExtended_OrderStable(t *testing.T) {
	a := map[string][]byte{"k1": []byte("v1"), "k2": []byte("v2")}
	b := map[string][]byte{"k2": []byte("v2"), "k1": []byte("v1")}
	if !bytes.Equal(s3lifecycle.HashExtended(a), s3lifecycle.HashExtended(b)) {
		t.Fatalf("hash should be insensitive to map iteration order")
	}
}

func TestHashExtended_DelimiterCollisionResistant(t *testing.T) {
	// Naively concatenated: "k1=v1k2v2" could collide with "k1=v1k" / "2v2".
	// Length-prefix encoding must keep them apart.
	a := map[string][]byte{"k1": []byte("v1"), "k2": []byte("v2")}
	b := map[string][]byte{"k1": []byte("v1k2v2")}
	if bytes.Equal(s3lifecycle.HashExtended(a), s3lifecycle.HashExtended(b)) {
		t.Fatalf("delimiter-forged Extended payloads must not collide")
	}
}

func TestHashExtended_NilEqualsEmpty(t *testing.T) {
	if got := s3lifecycle.HashExtended(nil); len(got) != 0 {
		t.Fatalf("nil should produce zero-length hash, got %d bytes", len(got))
	}
	if got := s3lifecycle.HashExtended(map[string][]byte{}); len(got) != 0 {
		t.Fatalf("empty map should produce zero-length hash, got %d bytes", len(got))
	}
}

func TestIdentityMatches_NilWantTreatedAsMatch(t *testing.T) {
	// Bootstrap callers that don't yet have an identity to CAS against
	// pass nil expected_identity; the server treats this as "no CAS".
	live := &s3_lifecycle_pb.EntryIdentity{MtimeNs: 1, Size: 2}
	if !identityMatches(live, nil) {
		t.Fatalf("nil want should match")
	}
}

func TestIdentityMatches_NilLiveDoesNotMatch(t *testing.T) {
	if identityMatches(nil, &s3_lifecycle_pb.EntryIdentity{MtimeNs: 1}) {
		t.Fatalf("nil live should not match a populated want")
	}
}

func TestIdentityMatches_AllFieldsCompared(t *testing.T) {
	base := &s3_lifecycle_pb.EntryIdentity{MtimeNs: 100, Size: 2048, HeadFid: "1,abc", ExtendedHash: []byte{0x01, 0x02}}
	cases := []struct {
		name string
		live *s3_lifecycle_pb.EntryIdentity
		want bool
	}{
		{"identical", &s3_lifecycle_pb.EntryIdentity{MtimeNs: 100, Size: 2048, HeadFid: "1,abc", ExtendedHash: []byte{0x01, 0x02}}, true},
		{"mtime-drift", &s3_lifecycle_pb.EntryIdentity{MtimeNs: 101, Size: 2048, HeadFid: "1,abc", ExtendedHash: []byte{0x01, 0x02}}, false},
		{"size-drift", &s3_lifecycle_pb.EntryIdentity{MtimeNs: 100, Size: 2049, HeadFid: "1,abc", ExtendedHash: []byte{0x01, 0x02}}, false},
		{"fid-drift", &s3_lifecycle_pb.EntryIdentity{MtimeNs: 100, Size: 2048, HeadFid: "1,xyz", ExtendedHash: []byte{0x01, 0x02}}, false},
		{"extended-drift", &s3_lifecycle_pb.EntryIdentity{MtimeNs: 100, Size: 2048, HeadFid: "1,abc", ExtendedHash: []byte{0x03, 0x04}}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := identityMatches(c.live, base); got != c.want {
				t.Fatalf("want %v, got %v", c.want, got)
			}
		})
	}
}

func TestLifecycleDelete_RejectsEmptyRequest(t *testing.T) {
	s := &S3ApiServer{}
	resp, err := s.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{})
	if err != nil {
		t.Fatalf("unexpected gRPC error: %v", err)
	}
	if resp.Outcome != s3_lifecycle_pb.LifecycleDeleteOutcome_BLOCKED {
		t.Fatalf("empty request should be BLOCKED, got %v", resp.Outcome)
	}
}

func TestLifecycleAbortMPU_RejectsTraversalUploadIDs(t *testing.T) {
	// "." and ".." pass the no-slash check but resolve to the bucket
	// root via util.JoinPath; they must be rejected before any rm call.
	s := &S3ApiServer{}
	cases := []string{
		"",
		".uploads",
		".uploads/",
		".uploads/.",
		".uploads/..",
		".uploads/u1/extra",
	}
	for _, path := range cases {
		t.Run(path, func(t *testing.T) {
			resp, err := s.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:     "bk",
				ObjectPath: path,
				ActionKind: s3_lifecycle_pb.ActionKind_ABORT_MPU,
			})
			if err != nil {
				t.Fatalf("unexpected gRPC error: %v", err)
			}
			if resp.Outcome != s3_lifecycle_pb.LifecycleDeleteOutcome_BLOCKED {
				t.Fatalf("path %q: outcome=%v reason=%q, want BLOCKED",
					path, resp.Outcome, resp.Reason)
			}
		})
	}
}

func TestLifecycleDispatch_AbortMPUAfterFetchIsBlocked(t *testing.T) {
	// LifecycleDelete routes ABORT_MPU to lifecycleAbortMPU before
	// getObjectEntry; reaching lifecycleDispatch with ABORT_MPU means
	// some caller bypassed that route. Defensive BLOCKED so a
	// regression there can't accidentally rm a real object via the
	// expiration paths.
	s := &S3ApiServer{}
	resp, err := s.lifecycleDispatch(nil, &s3_lifecycle_pb.LifecycleDeleteRequest{
		Bucket:     "bk",
		ObjectPath: "k",
		ActionKind: s3_lifecycle_pb.ActionKind_ABORT_MPU,
	}, &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}})
	if err != nil {
		t.Fatalf("unexpected gRPC error: %v", err)
	}
	if resp.Outcome != s3_lifecycle_pb.LifecycleDeleteOutcome_BLOCKED {
		t.Fatalf("ABORT_MPU at dispatch should be BLOCKED, got %v reason=%q", resp.Outcome, resp.Reason)
	}
	if !contains(resp.Reason, "ABORT_MPU dispatched after fetch") {
		t.Fatalf("reason should name the route bypass, got %q", resp.Reason)
	}
}

func TestLifecycleDispatch_UnknownActionKindIsBlocked(t *testing.T) {
	// An ActionKind value the proto doesn't define yet must produce a
	// FATAL outcome rather than fall through to a default delete path.
	s := &S3ApiServer{}
	const bogus = s3_lifecycle_pb.ActionKind(999)
	resp, err := s.lifecycleDispatch(nil, &s3_lifecycle_pb.LifecycleDeleteRequest{
		Bucket:     "bk",
		ObjectPath: "k",
		ActionKind: bogus,
	}, &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}})
	if err != nil {
		t.Fatalf("unexpected gRPC error: %v", err)
	}
	if resp.Outcome != s3_lifecycle_pb.LifecycleDeleteOutcome_BLOCKED {
		t.Fatalf("unknown action kind should be BLOCKED, got %v reason=%q", resp.Outcome, resp.Reason)
	}
	if !contains(resp.Reason, "unknown action_kind") {
		t.Fatalf("reason should name the unknown kind, got %q", resp.Reason)
	}
}

func TestLifecycleDispatch_NoncurrentRequiresVersionID(t *testing.T) {
	// Noncurrent / EXPIRED_DELETE_MARKER target a specific version; an
	// empty version_id is a writer-side bug and must be rejected before
	// any filer call. This pinning keeps the early-return in place so
	// a refactor doesn't accidentally let the empty-version_id path
	// reach deleteSpecificObjectVersion.
	s := &S3ApiServer{}
	for _, kind := range []s3_lifecycle_pb.ActionKind{
		s3_lifecycle_pb.ActionKind_NONCURRENT_DAYS,
		s3_lifecycle_pb.ActionKind_NEWER_NONCURRENT,
		s3_lifecycle_pb.ActionKind_EXPIRED_DELETE_MARKER,
	} {
		t.Run(kind.String(), func(t *testing.T) {
			resp, err := s.lifecycleDispatch(nil, &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:     "bk",
				ObjectPath: "k",
				ActionKind: kind,
				// VersionId intentionally empty
			}, &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}})
			if err != nil {
				t.Fatalf("unexpected gRPC error: %v", err)
			}
			if resp.Outcome != s3_lifecycle_pb.LifecycleDeleteOutcome_BLOCKED {
				t.Fatalf("kind %v with empty version_id should be BLOCKED, got %v reason=%q",
					kind, resp.Outcome, resp.Reason)
			}
			if !contains(resp.Reason, "version_id required") {
				t.Fatalf("reason should name the missing version_id, got %q", resp.Reason)
			}
		})
	}
}

// contains is a tiny helper so the tests above don't pull in strings
// just for a substring check.
func contains(haystack, needle string) bool {
	if len(needle) == 0 {
		return true
	}
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			return true
		}
	}
	return false
}

func TestEntryUsesMetadataOnlyDelete(t *testing.T) {
	cases := []struct {
		name  string
		entry *filer_pb.Entry
		want  bool
	}{
		{
			name:  "nil entry",
			entry: nil,
			want:  false,
		},
		{
			name:  "nil attributes",
			entry: &filer_pb.Entry{},
			want:  false,
		},
		{
			name:  "TtlSec=0 (no per-write stamp)",
			entry: &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{TtlSec: 0}},
			want:  false,
		},
		{
			name:  "TtlSec>0 (PR 9377 stamped a fast-path TTL)",
			entry: &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{TtlSec: 86400}},
			want:  true,
		},
		{
			name:  "TtlSec<0 should not happen but must not flip the path on",
			entry: &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{TtlSec: -1}},
			want:  false,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := entryUsesMetadataOnlyDelete(c.entry); got != c.want {
				t.Fatalf("want %v, got %v", c.want, got)
			}
		})
	}
}

func TestRecordMetadataOnlyIf_OnlyFiresWhenOn(t *testing.T) {
	// Counter must increment exactly once per (bucket, hex(rule_hash))
	// when on=true, and not at all when on=false. Other lifecycle paths
	// in the same suite share the global counter — use distinct bucket
	// names per test so series don't bleed.
	c := stats_collect.S3LifecycleMetadataOnlyCounter
	bucket := "bk-counter-on"
	hash := []byte{0xde, 0xad, 0xbe, 0xef, 0x01, 0x02, 0x03, 0x04}
	hexHash := "deadbeef01020304"

	before := testutil.ToFloat64(c.WithLabelValues(bucket, hexHash))
	recordMetadataOnlyIf(true, &s3_lifecycle_pb.LifecycleDeleteRequest{
		Bucket:   bucket,
		RuleHash: hash,
	})
	if got := testutil.ToFloat64(c.WithLabelValues(bucket, hexHash)); got != before+1 {
		t.Fatalf("on=true should bump by 1; before=%v after=%v", before, got)
	}

	beforeOff := testutil.ToFloat64(c.WithLabelValues("bk-counter-off", hexHash))
	recordMetadataOnlyIf(false, &s3_lifecycle_pb.LifecycleDeleteRequest{
		Bucket:   "bk-counter-off",
		RuleHash: hash,
	})
	if got := testutil.ToFloat64(c.WithLabelValues("bk-counter-off", hexHash)); got != beforeOff {
		t.Fatalf("on=false should not bump; before=%v after=%v", beforeOff, got)
	}
}

func TestRecordMetadataOnlyIf_NilRequestSafe(t *testing.T) {
	// A nil req is a defensive no-op; never panic on the prometheus
	// label call which would otherwise dereference req.Bucket.
	recordMetadataOnlyIf(true, nil)
}

func TestRecordMetadataOnlyIf_EmptyRuleHashCollapsesToEmptyLabel(t *testing.T) {
	// Bootstrap or test paths may not stamp a rule hash; the label
	// must end up as an empty string rather than panicking on
	// hex.EncodeToString(nil).
	c := stats_collect.S3LifecycleMetadataOnlyCounter
	bucket := "bk-counter-emptyhash"
	before := testutil.ToFloat64(c.WithLabelValues(bucket, ""))
	recordMetadataOnlyIf(true, &s3_lifecycle_pb.LifecycleDeleteRequest{Bucket: bucket})
	if got := testutil.ToFloat64(c.WithLabelValues(bucket, "")); got != before+1 {
		t.Fatalf("nil rule_hash should produce empty-label series; before=%v after=%v", before, got)
	}
}

func TestLifecycleDelete_RequiresAdminAuth(t *testing.T) {
	s := newTestS3IamCacheServer(t, testS3IamCacheSigningKey)
	_, err := s.LifecycleDelete(context.Background(), &s3_lifecycle_pb.LifecycleDeleteRequest{
		Bucket: "victim", ObjectPath: "important.dat",
		ActionKind: s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
	})
	if got, want := status.Code(err), codes.Unauthenticated; got != want {
		t.Fatalf("LifecycleDelete without token: got code %v, want %v (err=%v)", got, want, err)
	}
	bad := security.GenJwtForFilerAdmin(security.SigningKey("a-different-key"), 60)
	_, err = s.LifecycleDelete(s3IamCacheBearerCtx(string(bad)), &s3_lifecycle_pb.LifecycleDeleteRequest{
		Bucket: "victim", ObjectPath: "important.dat",
		ActionKind: s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
	})
	if got, want := status.Code(err), codes.Unauthenticated; got != want {
		t.Fatalf("LifecycleDelete with mis-signed token: got code %v, want %v (err=%v)", got, want, err)
	}
}

func TestLifecycleDelete_NoSigningKey_LocalPeerOnly(t *testing.T) {
	s := newTestS3IamCacheServer(t, "")
	_, err := s.LifecycleDelete(context.Background(), &s3_lifecycle_pb.LifecycleDeleteRequest{})
	if got, want := status.Code(err), codes.Unauthenticated; got != want {
		t.Fatalf("LifecycleDelete with no peer info: got code %v, want %v (err=%v)", got, want, err)
	}
	remoteCtx := peer.NewContext(context.Background(),
		&peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("203.0.113.7"), Port: 11111}})
	_, err = s.LifecycleDelete(remoteCtx, &s3_lifecycle_pb.LifecycleDeleteRequest{})
	if got, want := status.Code(err), codes.Unauthenticated; got != want {
		t.Fatalf("LifecycleDelete from remote peer: got code %v, want %v (err=%v)", got, want, err)
	}
	localCtx := peer.NewContext(context.Background(),
		&peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 11111}})
	resp, err := s.LifecycleDelete(localCtx, &s3_lifecycle_pb.LifecycleDeleteRequest{})
	if err != nil {
		t.Fatalf("LifecycleDelete from loopback without signing key: unexpected error %v", err)
	}
	if resp == nil || resp.Outcome != s3_lifecycle_pb.LifecycleDeleteOutcome_BLOCKED {
		t.Fatalf("expected BLOCKED for empty request without signing key, got %v", resp)
	}
}

func TestLifecycleReady_AuthorizesLikeLifecycleDelete(t *testing.T) {
	good := security.GenJwtForFilerAdmin(security.SigningKey(testS3IamCacheSigningKey), 60)
	bad := security.GenJwtForFilerAdmin(security.SigningKey("a-different-key"), 60)
	remoteCtx := peer.NewContext(context.Background(),
		&peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("203.0.113.7"), Port: 11111}})
	cases := []struct {
		name       string
		signingKey string
		ctx        context.Context
		want       codes.Code
	}{
		{"key, no token", testS3IamCacheSigningKey, context.Background(), codes.Unauthenticated},
		{"key, mis-signed token", testS3IamCacheSigningKey, s3IamCacheBearerCtx(string(bad)), codes.Unauthenticated},
		{"key, valid token", testS3IamCacheSigningKey, s3IamCacheBearerCtx(string(good)), codes.OK},
		{"no key, remote peer", "", remoteCtx, codes.Unauthenticated},
		{"no key, loopback peer", "", s3LocalPeerCtx(), codes.OK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestS3IamCacheServer(t, tc.signingKey)
			_, err := s.LifecycleReady(tc.ctx, &s3_lifecycle_pb.LifecycleReadyRequest{})
			if got := status.Code(err); got != tc.want {
				t.Fatalf("LifecycleReady: got code %v, want %v (err=%v)", got, tc.want, err)
			}
			_, deleteErr := s.LifecycleDelete(tc.ctx, &s3_lifecycle_pb.LifecycleDeleteRequest{})
			if got := status.Code(deleteErr); got != tc.want {
				t.Fatalf("LifecycleDelete disagrees: got code %v, want %v (err=%v)", got, tc.want, deleteErr)
			}
		})
	}
}

func TestLifecycleDelete_CurrentExpirationRequiresLatestVersion(t *testing.T) {
	listed := &filer_pb.Entry{
		Name:       "v_old",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 3}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("old")},
	}
	newer := &filer_pb.Entry{
		Name:       "v_new",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_100, FileSize: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("new")},
	}
	versionsDir := func(latestId string) *filer_pb.Entry {
		d := &filer_pb.Entry{Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
		if latestId != "" {
			d.Extended = map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte(latestId),
				s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + latestId),
			}
		}
		return d
	}
	nullOverwrite := &filer_pb.Entry{
		Name:       "obj",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_200, FileSize: 7},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,03637037d6", Size: 7}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")},
	}
	cases := []struct {
		name       string
		versioning string
		versionId  string
		listed     *filer_pb.Entry
		entries    map[string]*filer_pb.Entry
		outcome    s3_lifecycle_pb.LifecycleDeleteOutcome
	}{
		{"newer version", s3_constants.VersioningEnabled, "old", listed, map[string]*filer_pb.Entry{
			"/buckets/b/obj.versions":       versionsDir("new"),
			"/buckets/b/obj.versions/v_old": listed,
			"/buckets/b/obj.versions/v_new": newer,
		}, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED},
		{"null version written while suspended", s3_constants.VersioningSuspended, "old", listed, map[string]*filer_pb.Entry{
			"/buckets/b/obj":                nullOverwrite,
			"/buckets/b/obj.versions":       versionsDir(""),
			"/buckets/b/obj.versions/v_old": listed,
		}, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED},
		{"unaddressed null behind a newer version while suspended", s3_constants.VersioningSuspended, "", nullOverwrite, map[string]*filer_pb.Entry{
			"/buckets/b/obj":                nullOverwrite,
			"/buckets/b/obj.versions":       versionsDir("new"),
			"/buckets/b/obj.versions/v_new": newer,
		}, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED},
		{"still latest", s3_constants.VersioningEnabled, "old", listed, map[string]*filer_pb.Entry{
			"/buckets/b/obj.versions":       versionsDir("old"),
			"/buckets/b/obj.versions/v_old": listed,
		}, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE},
	}
	for _, kind := range []s3_lifecycle_pb.ActionKind{s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS, s3_lifecycle_pb.ActionKind_EXPIRATION_DATE} {
		for _, c := range cases {
			t.Run(kind.String()+"/"+c.name, func(t *testing.T) {
				entries := map[string]*filer_pb.Entry{}
				for k, v := range c.entries {
					entries[k] = proto.Clone(v).(*filer_pb.Entry)
				}
				fake := &ambiguousPutFiler{entries: entries, apply: true}
				s3a := newPutTestServer(t, startFakeFiler(t, fake))
				s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
				s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: c.versioning})
				resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
					Bucket:           "b",
					ObjectPath:       "obj",
					VersionId:        c.versionId,
					ActionKind:       kind,
					ExpectedIdentity: computeEntryIdentity(c.listed),
				})
				require.NoError(t, err)
				require.Equal(t, c.outcome, resp.Outcome, resp.Reason)
				if c.outcome == s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED {
					require.Equal(t, "VERSION_NOT_LATEST", resp.Reason)
					require.Zero(t, fake.txnCount, "no delete marker or delete may be written")
					require.Len(t, fake.entries, len(c.entries))
				}
			})
		}
	}
}

// While the pointer names no version, reads return the null object: it is the
// current one, and a noncurrent expiry must leave it.
func TestLifecycleDelete_NoncurrentExpiryKeepsCurrentNullVersion(t *testing.T) {
	null := &filer_pb.Entry{
		Name:       "obj",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 7},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,03637037d6", Size: 7}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")},
	}
	for _, tc := range []struct {
		name    string
		pointer map[string][]byte
		outcome s3_lifecycle_pb.LifecycleDeleteOutcome
	}{
		{"null marked latest", map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")}, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED},
		{"nothing recorded", nil, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED},
		{"a version id without its file", map[string][]byte{s3_constants.ExtLatestVersionIdKey: []byte("v1")}, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED},
		{"a version named latest", map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte("v1"),
			s3_constants.ExtLatestVersionFileNameKey: []byte("v_v1"),
		}, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/b/obj":          proto.Clone(null).(*filer_pb.Entry),
				"/buckets/b/obj.versions": {Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: tc.pointer},
			}}
			if tc.outcome == s3_lifecycle_pb.LifecycleDeleteOutcome_DONE {
				fake.entries["/buckets/b/obj.versions/v_v1"] = &filer_pb.Entry{Name: "v_v1", Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_001}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v1")}}
			}
			s3a := newPutTestServer(t, startFakeFiler(t, fake))
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})

			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "obj",
				VersionId:        "null",
				ActionKind:       s3_lifecycle_pb.ActionKind_NONCURRENT_DAYS,
				ExpectedIdentity: computeEntryIdentity(null),
			})
			require.NoError(t, err)
			require.Equal(t, tc.outcome, resp.Outcome, resp.Reason)
			_, kept := fake.entries["/buckets/b/obj"]
			require.Equal(t, tc.outcome == s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, kept)
		})
	}
}

// The guard reads the pointer on the write owner: a newer version the owner
// recorded but the gateway's filer has not seen yet makes the null noncurrent.
func TestLifecycleDelete_NoncurrentNullGuardReadsOwnerPointer(t *testing.T) {
	null := &filer_pb.Entry{
		Name:       "obj",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 7},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,03637037d6", Size: 7}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")},
	}
	local := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
		"/buckets/b/obj":          proto.Clone(null).(*filer_pb.Entry),
		"/buckets/b/obj.versions": {Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
	}}
	owner := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
		"/buckets/b/obj": proto.Clone(null).(*filer_pb.Entry),
		"/buckets/b/obj.versions": {Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte("v1"),
			s3_constants.ExtLatestVersionFileNameKey: []byte("v_v1"),
		}},
		"/buckets/b/obj.versions/v_v1": {Name: "v_v1", Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_001}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v1")}},
	}}
	ownerAddr := startFakeFiler(t, owner)
	s3a := newPutTestServer(t, startFakeFiler(t, local))
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, ownerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{ownerAddr}, 1)

	resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
		Bucket:           "b",
		ObjectPath:       "obj",
		VersionId:        "null",
		ActionKind:       s3_lifecycle_pb.ActionKind_NONCURRENT_DAYS,
		ExpectedIdentity: computeEntryIdentity(null),
	})
	require.NoError(t, err)
	require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, resp.Outcome, resp.Reason)
	require.NotContains(t, owner.entries, "/buckets/b/obj")
}

func TestLifecycleDelete_ExpiredAttemptWritesNoMarker(t *testing.T) {
	latest := &filer_pb.Entry{
		Name:       "v_old",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 3}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("old")},
	}
	for _, versioning := range []string{s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		t.Run(versioning, func(t *testing.T) {
			entries := map[string]*filer_pb.Entry{
				"/buckets/b/obj.versions": {Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey:       []byte("old"),
					s3_constants.ExtLatestVersionFileNameKey: []byte("v_old"),
				}},
				"/buckets/b/obj.versions/v_old": proto.Clone(latest).(*filer_pb.Entry),
			}
			fake := &ambiguousPutFiler{entries: entries, apply: true}
			s3a := newPutTestServer(t, startFakeFiler(t, fake))
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
			ctx, cancel := context.WithCancel(s3LocalPeerCtx())
			cancel()
			_, err := s3a.LifecycleDelete(ctx, &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "obj",
				VersionId:        "old",
				ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
				ExpectedIdentity: computeEntryIdentity(latest),
			})
			require.ErrorIs(t, err, context.Canceled)
			require.Zero(t, fake.txnCount, "an attempt past its deadline must not write a delete marker")
			require.Len(t, fake.entries, 2)
		})
	}
}

// suspendedNullServer serves a suspended bucket whose latest is the null
// object, with an older version that a lost delete marker would expose.
func suspendedNullServer(t *testing.T, routed bool) (*S3ApiServer, *ambiguousPutFiler, *filer_pb.Entry) {
	olderId := generateVersionId(true)
	older := &filer_pb.Entry{
		Name:       "v_" + olderId,
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_600_000_000, FileSize: 3},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 3}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte(olderId)},
	}
	null := &filer_pb.Entry{
		Name:       "obj",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 3}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")},
	}
	fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
		"/buckets/b/obj":                        proto.Clone(null).(*filer_pb.Entry),
		"/buckets/b/obj.versions":               {Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
		"/buckets/b/obj.versions/" + older.Name: proto.Clone(older).(*filer_pb.Entry),
	}}
	addr := startFakeFiler(t, fake)
	s3a := newPutTestServer(t, addr)
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})
	if routed {
		s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
		s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
	}
	return s3a, fake, null
}

func isMarkerTxn(req *filer_pb.ObjectTransactionRequest) bool {
	for _, m := range req.Mutations {
		if m.Type == filer_pb.ObjectMutation_PUT {
			return true
		}
	}
	return false
}

func requireLatestIsMarker(t *testing.T, s3a *S3ApiServer) {
	t.Helper()
	got, err := s3a.getLatestObjectVersion("b", "obj")
	require.NoError(t, err)
	require.Equal(t, "true", string(got.Extended[s3_constants.ExtDeleteMarkerKey]), "the older version must stay hidden behind the marker")
}

func TestLifecycleDelete_DeadlineDuringMarkerStillDeletesNull(t *testing.T) {
	s3a, fake, null := suspendedNullServer(t, true)
	ctx, cancel := context.WithCancel(s3LocalPeerCtx())
	defer cancel()
	fake.txnCheck = func(*filer_pb.ObjectTransactionRequest) { cancel() }
	resp, err := s3a.LifecycleDelete(ctx, &s3_lifecycle_pb.LifecycleDeleteRequest{
		Bucket:           "b",
		ObjectPath:       "obj",
		ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
		ExpectedIdentity: computeEntryIdentity(null),
	})
	require.NoError(t, err)
	require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, resp.Outcome, resp.Reason)
	require.Equal(t, 2, fake.txnCount, "the marker and the null delete")
	require.NotContains(t, fake.entries, "/buckets/b/obj")
	requireLatestIsMarker(t, s3a)
}

func TestLifecycleDelete_DeadlineDuringNullReadWritesNoMarker(t *testing.T) {
	nullReads := func(cancelAt int, cancel func()) int {
		s3a, fake, null := suspendedNullServer(t, true)
		reads := 0
		fake.beforeLookup = func(key string) {
			if key != "/buckets/b/obj" || fake.txnCount > 0 {
				return
			}
			if reads++; reads == cancelAt {
				cancel()
			}
		}
		ctx, stop := context.WithCancel(s3LocalPeerCtx())
		defer stop()
		if cancel == nil {
			cancel = stop
		}
		_, err := s3a.LifecycleDelete(ctx, &s3_lifecycle_pb.LifecycleDeleteRequest{
			Bucket:           "b",
			ObjectPath:       "obj",
			ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
			ExpectedIdentity: computeEntryIdentity(null),
		})
		if cancelAt > 0 {
			require.ErrorIs(t, err, context.Canceled)
			require.Zero(t, fake.txnCount, "an attempt past its deadline must not write a delete marker")
			require.Contains(t, fake.entries, "/buckets/b/obj")
		}
		return reads
	}
	last := nullReads(0, nil)
	require.Positive(t, last)
	nullReads(last, nil)
}

// A marker write that fails leaves the null version in place, so the retry
// still finds it latest and finishes the expiration.
func TestLifecycleDelete_SuspendedMarkerFailureLeavesNullForRetry(t *testing.T) {
	for _, routed := range []bool{true, false} {
		t.Run(fmt.Sprintf("routed=%v", routed), func(t *testing.T) {
			s3a, fake, null := suspendedNullServer(t, routed)
			failMarker := true
			fake.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
				fake.txnNoApply = failMarker && isMarkerTxn(req)
				fake.txnErr = nil
				if fake.txnNoApply {
					fake.txnErr = errors.New("owner unavailable")
				}
			}
			fake.createErr = errors.New("filer unavailable")
			req := &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "obj",
				ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
				ExpectedIdentity: computeEntryIdentity(null),
			}
			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), req)
			require.NoError(t, err)
			require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER, resp.Outcome, resp.Reason)
			require.Contains(t, fake.entries, "/buckets/b/obj", "the null version must outlive a failed marker")

			failMarker, fake.createErr = false, nil
			resp, err = s3a.LifecycleDelete(s3LocalPeerCtx(), req)
			require.NoError(t, err)
			require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, resp.Outcome, resp.Reason)
			require.NotContains(t, fake.entries, "/buckets/b/obj")
			requireLatestIsMarker(t, s3a)
		})
	}
}

// A routed null delete that fails retries rather than deleting through the
// default filer, which may not have the owner's newer null object yet.
func TestLifecycleDelete_RoutedNullDeleteFailureRetries(t *testing.T) {
	s3a, fake, null := suspendedNullServer(t, true)
	fake.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
		fake.txnNoApply = !isMarkerTxn(req)
		fake.txnErr = nil
		if fake.txnNoApply {
			fake.txnErr = errors.New("owner unavailable")
		}
	}
	resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
		Bucket:           "b",
		ObjectPath:       "obj",
		ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
		ExpectedIdentity: computeEntryIdentity(null),
	})
	require.NoError(t, err)
	require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER, resp.Outcome, resp.Reason)
	require.Contains(t, fake.entries, "/buckets/b/obj")
	requireLatestIsMarker(t, s3a)
}

func TestLifecycleDelete_RoutedNullDeleteObjectLockLookupFailureRetries(t *testing.T) {
	s3a, fake, null := suspendedNullServer(t, true)
	fake.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
		if isMarkerTxn(req) {
			s3a.bucketConfigCache.Remove("b")
			fake.lookupErr, fake.lookupFailKey = status.Error(codes.Unavailable, "filer unavailable"), "/buckets/b"
		}
	}
	resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
		Bucket:           "b",
		ObjectPath:       "obj",
		ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
		ExpectedIdentity: computeEntryIdentity(null),
	})
	require.NoError(t, err)
	require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER, resp.Outcome, resp.Reason)
	require.Equal(t, 1, fake.txnCount, "only the marker")
	require.Contains(t, fake.entries, "/buckets/b/obj")
}

// A null object written after the expiration read the old one is not deleted.
func TestLifecycleDelete_SuspendedNullRewrittenBeforeDeleteSurvives(t *testing.T) {
	for _, routed := range []bool{true, false} {
		t.Run(fmt.Sprintf("routed=%v", routed), func(t *testing.T) {
			s3a, fake, null := suspendedNullServer(t, routed)
			rewritten := proto.Clone(null).(*filer_pb.Entry)
			rewritten.Attributes.Mtime++
			rewritten.Chunks = []*filer_pb.FileChunk{{FileId: "3,03637037d6", Size: 3}}
			rewrite := func() { fake.entries["/buckets/b/obj"] = proto.Clone(rewritten).(*filer_pb.Entry) }
			fake.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
				if fake.txnCount == 1 {
					rewrite()
				}
			}
			fake.beforeCreate = rewrite
			var locked []string
			s3a.newObjectWriteLock = func(bucket, object string) (objectWriteLock, error) {
				locked = append(locked, bucket+"/"+object)
				return noopObjectWriteLock{}, nil
			}
			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "obj",
				ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
				ExpectedIdentity: computeEntryIdentity(null),
			})
			require.NoError(t, err)
			require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, resp.Outcome, resp.Reason)
			require.Contains(t, fake.entries, "/buckets/b/obj")
			require.Equal(t, "3,03637037d6", fake.entries["/buckets/b/obj"].Chunks[0].GetFileIdString())
			if !routed {
				require.Equal(t, []string{"b/obj", "b/obj"}, locked, "the marker, then the recheck and the delete, must hold the object write lock")
			}
		})
	}
}

// A noncurrent expiry of the null version deletes only the null object it
// validated: one a suspended PUT wrote since is current and stays. An attempt
// canceled before the delete deletes nothing.
func TestLifecycleDelete_NoncurrentNullRewrittenBeforeDeleteSurvives(t *testing.T) {
	for _, tc := range []struct{ routed, rewritten, canceled bool }{
		{routed: true}, {routed: true, rewritten: true}, {}, {rewritten: true}, {canceled: true},
	} {
		routed, rewritten := tc.routed, tc.rewritten
		t.Run(fmt.Sprintf("routed=%v/rewritten=%v/canceled=%v", routed, rewritten, tc.canceled), func(t *testing.T) {
			null := &filer_pb.Entry{
				Name:       "obj",
				Attributes: &filer_pb.FuseAttributes{Mtime: 1_600_000_000, FileSize: 3},
				Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 3}},
				Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")},
			}
			newerId := generateVersionId(true)
			fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/b/obj": proto.Clone(null).(*filer_pb.Entry),
				"/buckets/b/obj.versions": {Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey:       []byte(newerId),
					s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + newerId),
				}},
				"/buckets/b/obj.versions/v_" + newerId: {Name: "v_" + newerId, Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 4},
					Chunks: []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 4}}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(newerId)}},
			}}
			addr := startFakeFiler(t, fake)
			s3a := newPutTestServer(t, addr)
			publisher := withNotifications(t, s3a, &BucketConfig{Versioning: s3_constants.VersioningSuspended})
			if routed {
				s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
				s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
			}
			fresh := proto.Clone(null).(*filer_pb.Entry)
			fresh.Attributes.Mtime = 1_800_000_000
			fresh.Chunks = []*filer_pb.FileChunk{{FileId: "3,03637037d6", Size: 3}}
			rewrite := func() {
				if rewritten {
					fake.entries["/buckets/b/obj"] = proto.Clone(fresh).(*filer_pb.Entry)
				}
			}
			fake.txnCheck = func(*filer_pb.ObjectTransactionRequest) { rewrite() }
			ctx, cancel := context.WithCancel(s3LocalPeerCtx())
			defer cancel()
			s3a.newObjectWriteLock = func(bucket, object string) (objectWriteLock, error) {
				rewrite()
				if tc.canceled {
					cancel()
				}
				return noopObjectWriteLock{}, nil
			}

			resp, err := s3a.LifecycleDelete(ctx, &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "obj",
				VersionId:        "null",
				ActionKind:       s3_lifecycle_pb.ActionKind_NONCURRENT_DAYS,
				ExpectedIdentity: computeEntryIdentity(null),
			})
			require.NoError(t, err)
			if tc.canceled {
				require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER, resp.Outcome, resp.Reason)
				require.Equal(t, "3,01637037d6", fake.entries["/buckets/b/obj"].Chunks[0].GetFileIdString())
				require.Empty(t, publisher.published())
				return
			}
			if !rewritten {
				require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, resp.Outcome, resp.Reason)
				require.NotContains(t, fake.entries, "/buckets/b/obj")
				expired := publishedRecords(t, publisher)["expired"]
				require.Equal(t, "LifecycleExpiration:Delete", expired.Name)
				require.Equal(t, "obj", expired.Key)
				require.Equal(t, "null", expired.VersionID)
				return
			}
			require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, resp.Outcome, resp.Reason)
			require.Equal(t, "STALE_IDENTITY", resp.Reason)
			require.Empty(t, publisher.published())
			require.Contains(t, fake.entries, "/buckets/b/obj")
			require.Equal(t, "3,03637037d6", fake.entries["/buckets/b/obj"].Chunks[0].GetFileIdString())
		})
	}
}

// An expiration in an unversioned bucket deletes only the object it checked: one
// that a PUT wrote since is new and stays.
func TestLifecycleDelete_UnversionedRewrittenBeforeDeleteSurvives(t *testing.T) {
	for _, tc := range []struct{ routed, rewritten bool }{{true, true}, {true, false}, {false, true}, {false, false}} {
		t.Run(fmt.Sprintf("routed=%v/rewritten=%v", tc.routed, tc.rewritten), func(t *testing.T) {
			s3a, fake, expired := suspendedNullServer(t, tc.routed)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b"})
			rewrite := func() {
				if tc.rewritten {
					fresh := proto.Clone(expired).(*filer_pb.Entry)
					fresh.Attributes.Mtime = 1_800_000_000
					fresh.Chunks = []*filer_pb.FileChunk{{FileId: "3,03637037d6", Size: 3}}
					fake.entries["/buckets/b/obj"] = fresh
				}
			}
			fake.beforeDelete = rewrite
			fake.txnCheck = func(*filer_pb.ObjectTransactionRequest) { rewrite() }
			s3a.newObjectWriteLock = func(string, string) (objectWriteLock, error) {
				rewrite()
				return noopObjectWriteLock{}, nil
			}

			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "obj",
				ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
				ExpectedIdentity: computeEntryIdentity(expired),
			})
			require.NoError(t, err)
			if !tc.rewritten {
				require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, resp.Outcome, resp.Reason)
				require.NotContains(t, fake.entries, "/buckets/b/obj")
				return
			}
			require.Contains(t, fake.entries, "/buckets/b/obj", "the new object was deleted")
			require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, resp.Outcome, resp.Reason)
			require.Equal(t, "STALE_IDENTITY", resp.Reason)
		})
	}
}

// A null PUT that lands after a suspended expiration validated a named version
// is neither hidden nor deleted, whether it lands before the null read or
// before the routed marker commit.
func TestLifecycleDelete_SuspendedPutOverNamedVersionSurvives(t *testing.T) {
	old := &filer_pb.Entry{
		Name:       "v_old",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 3}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("old")},
	}
	fresh := &filer_pb.Entry{
		Name:       "obj",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_100, FileSize: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")},
	}
	cases := []struct {
		name   string
		routed bool
		atRead bool
	}{
		{"routed/at-null-read", true, true},
		{"routed/at-marker", true, false},
		{"unrouted/at-null-read", false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/b/obj.versions/v_old": proto.Clone(old).(*filer_pb.Entry),
				"/buckets/b/obj.versions": {Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey:       []byte("old"),
					s3_constants.ExtLatestVersionFileNameKey: []byte("v_old"),
				}},
			}}
			put := func() {
				if _, ok := fake.entries["/buckets/b/obj"]; ok {
					return
				}
				fake.entries["/buckets/b/obj"] = proto.Clone(fresh).(*filer_pb.Entry)
				pointer := fake.entries["/buckets/b/obj.versions"]
				delete(pointer.Extended, s3_constants.ExtLatestVersionIdKey)
				delete(pointer.Extended, s3_constants.ExtLatestVersionFileNameKey)
				pointer.Extended[s3_constants.ExtNullVersionIsLatestKey] = []byte("true")
			}
			if tc.atRead {
				fake.beforeLookup = func(key string) {
					if key == "/buckets/b/obj" {
						put()
					}
				}
			} else {
				fake.txnCheck = func(*filer_pb.ObjectTransactionRequest) { put() }
			}
			addr := startFakeFiler(t, fake)
			s3a := newPutTestServer(t, addr)
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})
			if tc.routed {
				s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
				s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
			}
			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "obj",
				VersionId:        "old",
				ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
				ExpectedIdentity: computeEntryIdentity(old),
			})
			require.NoError(t, err)
			require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, resp.Outcome, resp.Reason)
			require.Equal(t, "VERSION_NOT_LATEST", resp.Reason)
			require.Contains(t, fake.entries, "/buckets/b/obj")
			for key, e := range fake.entries {
				require.NotEqual(t, "true", string(e.Extended[s3_constants.ExtDeleteMarkerKey]), key)
			}
		})
	}
}

// The object "dir/" is not versioned: expiring it removes it, as DeleteObject
// does, also over a history an earlier delete marker left. A plain directory
// is left alone, and so is an object "dir/.versions" beside it.
func TestLifecycleDelete_ExpiresFolderObject(t *testing.T) {
	folder := s3_constants.FolderMimeType
	for _, tc := range []struct {
		name, mime                                string
		history, dataVersion, rewrite, lookupFail bool
		versionsObject                            bool // "dir/.versions" is an object of an unversioned bucket
		versionsKeys                              bool // keys under "dir/.versions/" of an unversioned bucket
		writtenUnder                              bool // a key is written under the history while it is dropped
		writtenMeanwhile                          bool // "dir/" is written again while the history is dropped, the lock lapsed
		versionsPut                               bool // "dir/.versions/" is written as a folder object while the history is dropped
		noTransactions                            bool // the filer predates ObjectTransaction
		outcome                                   s3_lifecycle_pb.LifecycleDeleteOutcome
		reason                                    string
		object                                    bool // "dir/" is still an object afterwards
	}{
		{name: "folder object", mime: folder, outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_DONE},
		{name: "folder object under a delete marker", mime: folder, history: true, outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_DONE},
		{name: "folder object over a version with data", mime: folder, history: true, dataVersion: true, outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, reason: "HOLDS_VERSIONS", object: true},
		{name: "folder object written again while its history is dropped", mime: folder, history: true, writtenMeanwhile: true, outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, reason: "STALE_IDENTITY", object: true},
		{name: "folder object on a filer without transactions", mime: folder, noTransactions: true, outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, reason: "NO_OBJECT_TRANSACTION", object: true},
		{name: "folder object under a delete marker, with dir/.versions/ written meanwhile", mime: folder, history: true, versionsPut: true, outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_DONE},
		{name: "folder object under a delete marker, with a key written under the history meanwhile", mime: folder, history: true, writtenUnder: true, outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_DONE},
		{name: "folder object written again before the lock", mime: folder, rewrite: true, outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, object: true},
		{name: "folder object written again, then unreadable under the lock", mime: folder, rewrite: true, lookupFail: true, outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER, object: true},
		{name: "folder object beside the object dir/.versions", mime: folder, versionsObject: true, outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_DONE},
		{name: "folder object over keys under dir/.versions/", mime: folder, versionsKeys: true, outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_DONE},
		{name: "plain directory", outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entry := &filer_pb.Entry{Name: "dir", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, Mime: tc.mime}}
			fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{"/buckets/b/dir": proto.Clone(entry).(*filer_pb.Entry)}}
			if tc.history {
				fake.entries["/buckets/b/dir/.versions"] = &filer_pb.Entry{Name: s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey:       []byte("m1"),
					s3_constants.ExtLatestVersionFileNameKey: []byte("v_m1"),
				}}
				fake.entries["/buckets/b/dir/.versions/v_m1"] = &filer_pb.Entry{Name: "v_m1", Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					s3_constants.ExtVersionIdKey:    []byte("m1"),
					s3_constants.ExtDeleteMarkerKey: []byte("true"),
				}}
				if tc.dataVersion {
					delete(fake.entries["/buckets/b/dir/.versions/v_m1"].Extended, s3_constants.ExtDeleteMarkerKey)
				}
			}
			if tc.noTransactions {
				fake.txnNoApply, fake.txnErr = true, status.Error(codes.Unimplemented, "ObjectTransaction")
			}
			fake.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
				if req.ConditionKey != "/buckets/b/dir/.versions" {
					return
				}
				if tc.writtenMeanwhile {
					fake.entries["/buckets/b/dir"].Attributes.Mtime++
				}
				if tc.versionsPut {
					fake.entries["/buckets/b/dir/.versions"].Attributes.Mime = folder
				}
				if tc.writtenUnder {
					fake.entries["/buckets/b/dir/.versions/young"] = &filer_pb.Entry{Name: "young", Content: []byte("data"), Attributes: &filer_pb.FuseAttributes{FileSize: 4}}
				}
			}
			versioning := s3_constants.VersioningEnabled
			if tc.versionsObject {
				versioning = ""
				fake.entries["/buckets/b/dir/.versions"] = &filer_pb.Entry{Name: s3_constants.VersionsFolder, Content: []byte("data"), Attributes: &filer_pb.FuseAttributes{FileSize: 4}}
			}
			if tc.versionsKeys {
				versioning = ""
				fake.entries["/buckets/b/dir/.versions"] = &filer_pb.Entry{Name: s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
				fake.entries["/buckets/b/dir/.versions/photo"] = &filer_pb.Entry{Name: "photo", Content: []byte("data"), Attributes: &filer_pb.FuseAttributes{FileSize: 4}}
			}
			s3a := newPutTestServer(t, startFakeFiler(t, fake))
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
			s3a.newObjectWriteLock = func(string, string) (objectWriteLock, error) {
				if tc.rewrite {
					fake.entries["/buckets/b/dir"].Attributes.Mtime++
				}
				if tc.lookupFail {
					// only the first read under the lock fails
					fake.lookupErr, fake.lookupFailKey = status.Error(codes.Unavailable, "filer unavailable"), "/buckets/b/dir"
					failed := false
					fake.beforeLookup = func(key string) {
						if key == fake.lookupFailKey {
							if failed {
								fake.lookupErr = nil
							}
							failed = true
						}
					}
				}
				return nil, nil
			}

			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "dir/",
				ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
				ExpectedIdentity: computeEntryIdentity(entry),
			})
			require.NoError(t, err)
			require.Equal(t, tc.outcome, resp.Outcome, resp.Reason)
			if tc.reason != "" {
				require.Equal(t, tc.reason, resp.Reason)
			}
			left := fake.entries["/buckets/b/dir"]
			require.Equal(t, tc.object, left != nil && left.IsDirectoryKeyObject())
			if tc.mime == "" {
				require.Len(t, fake.entries, 1, "no delete marker is written")
			}
			if tc.dataVersion {
				require.Contains(t, fake.entries, "/buckets/b/dir/.versions/v_m1", "a version with data is kept")
			}
			if tc.versionsObject {
				require.Contains(t, fake.entries, "/buckets/b/dir/.versions", "the object dir/.versions is kept")
			}
			if tc.versionsKeys {
				require.Contains(t, fake.entries, "/buckets/b/dir/.versions/photo", "a key under dir/.versions/ is kept")
			}
			if tc.writtenUnder {
				require.Contains(t, fake.entries, "/buckets/b/dir/.versions/young", "a key written meanwhile is kept")
			}
			if tc.versionsPut {
				require.True(t, fake.entries["/buckets/b/dir/.versions"].IsDirectoryKeyObject(), "the folder object dir/.versions/ written meanwhile is kept")
			}
		})
	}
}

// filerWithoutTransactions answers as a filer from before ObjectTransaction.
type filerWithoutTransactions struct{ *ambiguousPutFiler }

func (*filerWithoutTransactions) ObjectTransaction(context.Context, *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	return nil, status.Error(codes.Unimplemented, "unknown method ObjectTransaction")
}

// The object "a" stays on the directory entry "a" once "a/b" is written. Expiring
// it takes the data off the entry and leaves the directory to "a/b".
func TestLifecycleDelete_ExpiresObjectWithKeysUnderIt(t *testing.T) {
	for _, tc := range []struct {
		name    string
		rewrite bool
		old     bool // a filer without transactions
		outcome s3_lifecycle_pb.LifecycleDeleteOutcome
	}{
		{"expired", false, false, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE},
		{"written again before the delete", true, false, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED},
		{"written again, filer without transactions", true, true, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entry := &filer_pb.Entry{
				Name:        "a",
				IsDirectory: true,
				Attributes:  &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
				Content:     []byte("abc"),
				Extended:    map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")},
			}
			fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/b/a":   proto.Clone(entry).(*filer_pb.Entry),
				"/buckets/b/a/b": {Name: "b", Attributes: &filer_pb.FuseAttributes{}},
			}}
			var filer filer_pb.SeaweedFilerServer = fake
			if tc.old {
				filer = &filerWithoutTransactions{fake}
			}
			s3a := newPutTestServer(t, startFakeFiler(t, filer))
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b"})
			s3a.newObjectWriteLock = func(string, string) (objectWriteLock, error) {
				if tc.rewrite {
					fake.entries["/buckets/b/a"].Attributes.Mtime++
				}
				return nil, nil
			}

			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "a",
				ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
				ExpectedIdentity: computeEntryIdentity(entry),
			})
			require.NoError(t, err)
			require.Equal(t, tc.outcome, resp.Outcome, resp.Reason)
			require.Contains(t, fake.entries, "/buckets/b/a/b")
			left := fake.entries["/buckets/b/a"]
			require.NotNil(t, left)
			require.Equal(t, tc.rewrite, left.IsPrefixObject())
			require.Equal(t, tc.rewrite, len(left.Content) > 0)
		})
	}
}

// A timed-out attempt can still be running when its retry writes the marker;
// the stale attempt's commit then finds the pointer moved and adds no second one.
func TestLifecycleDelete_OverlappingAttemptWritesOneMarker(t *testing.T) {
	latest := &filer_pb.Entry{
		Name:       "v_old",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 3}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("old")},
	}
	retryMarker := &filer_pb.Entry{
		Name:       "v_retry",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_100},
		Extended: map[string][]byte{
			s3_constants.ExtVersionIdKey:    []byte("retry"),
			s3_constants.ExtDeleteMarkerKey: []byte("true"),
		},
	}
	cases := []struct {
		versioning string
		markerTxn  int
		outcome    s3_lifecycle_pb.LifecycleDeleteOutcome
	}{
		{s3_constants.VersioningEnabled, 1, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED},
		{s3_constants.VersioningSuspended, 1, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE},
	}
	for _, tc := range cases {
		t.Run(tc.versioning, func(t *testing.T) {
			fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/b/obj.versions": {Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey:       []byte("old"),
					s3_constants.ExtLatestVersionFileNameKey: []byte("v_old"),
				}},
				"/buckets/b/obj.versions/v_old": proto.Clone(latest).(*filer_pb.Entry),
			}}
			fake.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
				if fake.txnCount != tc.markerTxn {
					return
				}
				fake.entries["/buckets/b/obj.versions/v_retry"] = proto.Clone(retryMarker).(*filer_pb.Entry)
				pointer := fake.entries["/buckets/b/obj.versions"]
				pointer.Extended[s3_constants.ExtLatestVersionIdKey] = []byte("retry")
				pointer.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_retry")
				pointer.Extended[s3_constants.ExtLatestVersionIsDeleteMarker] = []byte("true")
			}
			addr := startFakeFiler(t, fake)
			s3a := newPutTestServer(t, addr)
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: tc.versioning})
			s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "obj",
				VersionId:        "old",
				ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
				ExpectedIdentity: computeEntryIdentity(latest),
			})
			require.NoError(t, err)
			require.Equal(t, tc.outcome, resp.Outcome, resp.Reason)
			var markers []string
			for key, e := range fake.entries {
				if string(e.Extended[s3_constants.ExtDeleteMarkerKey]) == "true" {
					markers = append(markers, key)
				}
			}
			require.Equal(t, []string{"/buckets/b/obj.versions/v_retry"}, markers)
		})
	}
}

// A version promoted after the expiration checks passed must not be hidden by
// the marker: the conflict retry finds a different latest and resolves stale.
func TestLifecycleDelete_VersionPromotedBeforeMarkerIsNotHidden(t *testing.T) {
	latest := &filer_pb.Entry{
		Name:       "v_old",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 3}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("old")},
	}
	promoted := &filer_pb.Entry{
		Name:       "v_new",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_100, FileSize: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("new")},
	}
	for _, versionId := range []string{"old", ""} {
		t.Run("version="+versionId, func(t *testing.T) {
			fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/b/obj.versions": {Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey:       []byte("old"),
					s3_constants.ExtLatestVersionFileNameKey: []byte("v_old"),
				}},
				"/buckets/b/obj.versions/v_old": proto.Clone(latest).(*filer_pb.Entry),
			}}
			fake.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
				if fake.txnCount != 1 {
					return
				}
				fake.entries["/buckets/b/obj.versions/v_new"] = proto.Clone(promoted).(*filer_pb.Entry)
				pointer := fake.entries["/buckets/b/obj.versions"]
				pointer.Extended[s3_constants.ExtLatestVersionIdKey] = []byte("new")
				pointer.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_new")
			}
			addr := startFakeFiler(t, fake)
			s3a := newPutTestServer(t, addr)
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
			s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "obj",
				VersionId:        versionId,
				ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
				ExpectedIdentity: computeEntryIdentity(latest),
			})
			require.NoError(t, err)
			require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, resp.Outcome, resp.Reason)
			require.Equal(t, "VERSION_NOT_LATEST", resp.Reason)
			for key, e := range fake.entries {
				require.NotEqual(t, "true", string(e.Extended[s3_constants.ExtDeleteMarkerKey]), key)
			}
		})
	}
}

func TestLifecycleDelete_VersionPromotedOverNullBeforeMarkerIsNotHidden(t *testing.T) {
	null := &filer_pb.Entry{
		Name:       "obj",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 3}},
	}
	promoted := &filer_pb.Entry{
		Name:       "v_new",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_100, FileSize: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("new")},
	}
	for _, versionId := range []string{"null", ""} {
		t.Run("version="+versionId, func(t *testing.T) {
			fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/b/obj": proto.Clone(null).(*filer_pb.Entry),
				"/buckets/b/obj.versions": {Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					s3_constants.ExtNullVersionIsLatestKey: []byte("true"),
				}},
			}}
			fake.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
				if fake.txnCount != 1 {
					return
				}
				fake.entries["/buckets/b/obj.versions/v_new"] = proto.Clone(promoted).(*filer_pb.Entry)
				pointer := fake.entries["/buckets/b/obj.versions"]
				delete(pointer.Extended, s3_constants.ExtNullVersionIsLatestKey)
				pointer.Extended[s3_constants.ExtLatestVersionIdKey] = []byte("new")
				pointer.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_new")
			}
			addr := startFakeFiler(t, fake)
			s3a := newPutTestServer(t, addr)
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
			s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "obj",
				VersionId:        versionId,
				ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
				ExpectedIdentity: computeEntryIdentity(null),
			})
			require.NoError(t, err)
			require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, resp.Outcome, resp.Reason)
			require.Equal(t, "VERSION_NOT_LATEST", resp.Reason)
			for key, e := range fake.entries {
				require.NotEqual(t, "true", string(e.Extended[s3_constants.ExtDeleteMarkerKey]), key)
			}
		})
	}
}

func TestLifecycleDelete_SuspendedPutOverVersionBeforeMarkerIsNotHidden(t *testing.T) {
	old := &filer_pb.Entry{
		Name:       "v_old",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 3}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("old")},
	}
	fresh := &filer_pb.Entry{
		Name:       "obj",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_100, FileSize: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}},
	}
	for _, versionId := range []string{"old", ""} {
		t.Run("version="+versionId, func(t *testing.T) {
			fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/b/obj.versions/v_old": proto.Clone(old).(*filer_pb.Entry),
				"/buckets/b/obj.versions": {Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey:       []byte("old"),
					s3_constants.ExtLatestVersionFileNameKey: []byte("v_old"),
				}},
			}}
			fake.txnCheck = func(*filer_pb.ObjectTransactionRequest) {
				if fake.txnCount != 1 {
					return
				}
				fake.entries["/buckets/b/obj"] = proto.Clone(fresh).(*filer_pb.Entry)
				pointer := fake.entries["/buckets/b/obj.versions"]
				delete(pointer.Extended, s3_constants.ExtLatestVersionIdKey)
				delete(pointer.Extended, s3_constants.ExtLatestVersionFileNameKey)
				pointer.Extended[s3_constants.ExtNullVersionIsLatestKey] = []byte("true")
			}
			addr := startFakeFiler(t, fake)
			s3a := newPutTestServer(t, addr)
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
			s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "obj",
				VersionId:        versionId,
				ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
				ExpectedIdentity: computeEntryIdentity(old),
			})
			require.NoError(t, err)
			require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, resp.Outcome, resp.Reason)
			require.Equal(t, "VERSION_NOT_LATEST", resp.Reason)
			for key, e := range fake.entries {
				require.NotEqual(t, "true", string(e.Extended[s3_constants.ExtDeleteMarkerKey]), key)
			}
		})
	}
}

func TestLifecycleDelete_NullUnderIdOnlyPointerExpires(t *testing.T) {
	null := &filer_pb.Entry{
		Name:       "obj",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 3}},
	}
	for _, versionId := range []string{"null", ""} {
		t.Run("version="+versionId, func(t *testing.T) {
			fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/b/obj": proto.Clone(null).(*filer_pb.Entry),
				"/buckets/b/obj.versions": {Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey: []byte("old"),
				}},
			}}
			addr := startFakeFiler(t, fake)
			s3a := newPutTestServer(t, addr)
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
			s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "obj",
				VersionId:        versionId,
				ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
				ExpectedIdentity: computeEntryIdentity(null),
			})
			require.NoError(t, err)
			require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, resp.Outcome, resp.Reason)
			markers := 0
			for _, e := range fake.entries {
				if string(e.Extended[s3_constants.ExtDeleteMarkerKey]) == "true" {
					markers++
				}
			}
			require.Equal(t, 1, markers)
		})
	}
}

type releaseObjectWriteLock func()

func (r releaseObjectWriteLock) StopShortLivedLock() error {
	r()
	return nil
}

// Off the ring a PUT that commits between the marker's pointer read and its
// write would be hidden; holding the object write lock makes it wait and land
// after the marker instead.
func TestLifecycleDelete_UnroutedMarkerHoldsObjectWriteLock(t *testing.T) {
	old := &filer_pb.Entry{
		Name:       "v_old",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 3}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("old")},
	}
	fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
		"/buckets/b/obj.versions/v_old": proto.Clone(old).(*filer_pb.Entry),
		"/buckets/b/obj.versions": {Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte("old"),
			s3_constants.ExtLatestVersionFileNameKey: []byte("v_old"),
		}},
	}}
	interleavedId := generateVersionId(true)
	put := func(id string) {
		fake.entries["/buckets/b/obj.versions/v_"+id] = &filer_pb.Entry{
			Name:       "v_" + id,
			Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_100, FileSize: 5},
			Chunks:     []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}},
			Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)},
		}
		pointer := fake.entries["/buckets/b/obj.versions"]
		pointer.Extended[s3_constants.ExtLatestVersionIdKey] = []byte(id)
		pointer.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_" + id)
		delete(pointer.Extended, s3_constants.ExtLatestVersionIsDeleteMarker)
	}
	held, waiting, putDone := false, false, false
	fake.beforeCreate = func() {
		switch {
		case putDone || waiting:
		case held:
			waiting = true
		default:
			put(interleavedId)
			putDone = true
		}
	}
	addr := startFakeFiler(t, fake)
	s3a := newPutTestServer(t, addr)
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
	s3a.newObjectWriteLock = func(bucket, object string) (objectWriteLock, error) {
		held = true
		return releaseObjectWriteLock(func() {
			fake.mu.Lock()
			defer fake.mu.Unlock()
			held = false
			if waiting {
				put(generateVersionId(true))
				putDone = true
			}
		}), nil
	}
	resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
		Bucket:           "b",
		ObjectPath:       "obj",
		VersionId:        "old",
		ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
		ExpectedIdentity: computeEntryIdentity(old),
	})
	require.NoError(t, err)
	require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, resp.Outcome, resp.Reason)
	require.True(t, putDone)
	latest, err := s3a.getLatestObjectVersion("b", "obj")
	require.NoError(t, err)
	require.NotEqual(t, "true", string(latest.Extended[s3_constants.ExtDeleteMarkerKey]), "the PUT must not be hidden by the marker")
}

// Expired-marker cleanup removes a marker that a lock was recorded on: markers
// are never WORM-protected, so the routed delete carries no WORM guard.
func TestLifecycleDelete_LockedExpiredDeleteMarkerSkipsWormGuard(t *testing.T) {
	marker := &filer_pb.Entry{
		Name:       "v_m1",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000},
		Extended: map[string][]byte{
			s3_constants.ExtVersionIdKey:    []byte("m1"),
			s3_constants.ExtDeleteMarkerKey: []byte("true"),
			s3_constants.ExtLegalHoldKey:    []byte(s3_constants.LegalHoldOn),
		},
	}
	fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
		"/buckets/b/obj.versions": {
			Name:        "obj" + s3_constants.VersionsFolder,
			IsDirectory: true,
			Attributes:  &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte("m1"),
				s3_constants.ExtLatestVersionFileNameKey: []byte("v_m1"),
			},
		},
		"/buckets/b/obj.versions/v_m1": proto.Clone(marker).(*filer_pb.Entry),
	}}
	var conditions []*filer_pb.WriteCondition
	fake.txnCheck = func(req *filer_pb.ObjectTransactionRequest) { conditions = append(conditions, req.GetCondition()) }
	addr := startFakeFiler(t, fake)
	s3a := newPutTestServer(t, addr)
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{
		Name:             "b",
		Versioning:       s3_constants.VersioningEnabled,
		ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled},
	})
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)

	resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
		Bucket:           "b",
		ObjectPath:       "obj",
		VersionId:        "m1",
		ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRED_DELETE_MARKER,
		ExpectedIdentity: computeEntryIdentity(marker),
	})
	require.NoError(t, err)
	require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, resp.Outcome, resp.Reason)
	require.Len(t, conditions, 1)
	require.Nil(t, conditions[0], "marker delete must not carry WORM guards")
}

// A transient filer error during the object-lock check must remain retryable.
// It is not a lock, so the version must not be skipped as if lock-protected.
func TestLifecycleDelete_ObjectLockCheckTransportErrorRetries(t *testing.T) {
	oldVersion := &filer_pb.Entry{
		Name:       "v_1",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 3}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("1")},
	}
	newVersion := &filer_pb.Entry{
		Name:       "v_2",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_100, FileSize: 3},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 3}},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("2")},
	}
	entries := map[string]*filer_pb.Entry{
		"/buckets/b/obj.versions": {
			Name:        "obj.versions",
			IsDirectory: true,
			Attributes:  &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte("2"),
				s3_constants.ExtLatestVersionFileNameKey: []byte("v_2"),
			},
		},
		"/buckets/b/obj.versions/v_1": oldVersion,
		"/buckets/b/obj.versions/v_2": newVersion,
	}
	fake := &ambiguousPutFiler{entries: entries, apply: true}
	versionKey := "/buckets/b/obj.versions/v_1"
	lookups := 0
	fake.beforeLookup = func(key string) {
		if key != versionKey {
			return
		}
		if lookups++; lookups == 2 {
			fake.lookupErr = status.Error(codes.Unavailable, "filer unavailable")
			fake.lookupFailKey = key
		}
	}
	addr := startFakeFiler(t, fake)
	s3a := newPutTestServer(t, addr)
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{
		Name:             "b",
		Versioning:       s3_constants.VersioningEnabled,
		ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled},
	})
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)

	resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
		Bucket:           "b",
		ObjectPath:       "obj",
		VersionId:        "1",
		ActionKind:       s3_lifecycle_pb.ActionKind_NONCURRENT_DAYS,
		ExpectedIdentity: computeEntryIdentity(oldVersion),
	})
	require.NoError(t, err)
	require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER, resp.Outcome, resp.Reason)
	require.Contains(t, resp.Reason, "TRANSPORT_ERROR: lock check:")
	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Equal(t, 2, lookups)
	require.Contains(t, fake.entries, versionKey)
}

// The history of a folder object is checked the same way.
func TestLifecycleDelete_FolderHistoryLockCheckErrorRetries(t *testing.T) {
	marker := &filer_pb.Entry{Name: "dir", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, Mime: s3_constants.FolderMimeType}}
	versionKey := "/buckets/b/dir/.versions/v_m1"
	for _, tc := range []struct {
		name      string
		lookupErr error
		outcome   s3_lifecycle_pb.LifecycleDeleteOutcome
	}{
		{name: "failed check", lookupErr: status.Error(codes.Unavailable, "filer unavailable"), outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER},
		{name: "no lock", outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_DONE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/b/dir": marker,
				"/buckets/b/dir/.versions": {Name: s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey:       []byte("m1"),
					s3_constants.ExtLatestVersionFileNameKey: []byte("v_m1"),
				}},
				versionKey: {Name: "v_m1", Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
					s3_constants.ExtVersionIdKey:    []byte("m1"),
					s3_constants.ExtDeleteMarkerKey: []byte("true"),
				}},
			}}
			fake.lookupFailKey = versionKey
			fake.lookupErr = tc.lookupErr
			s3a := newPutTestServer(t, startFakeFiler(t, fake))
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{
				Name:             "b",
				Versioning:       s3_constants.VersioningEnabled,
				ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled},
			})
			s3a.newObjectWriteLock = func(string, string) (objectWriteLock, error) { return nil, nil }

			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "dir/",
				ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
				ExpectedIdentity: computeEntryIdentity(marker),
			})
			require.NoError(t, err)
			require.Equal(t, tc.outcome, resp.Outcome, resp.Reason)
		})
	}
}

// A worker retries a request whose reply it lost; the replay must resolve
// against what the first attempt already did.
func TestLifecycleDelete_ReplayAfterLostReply(t *testing.T) {
	version := func(id string, mtime int64, extra map[string][]byte) *filer_pb.Entry {
		e := &filer_pb.Entry{
			Name:       "v_" + id,
			Attributes: &filer_pb.FuseAttributes{Mtime: mtime, FileSize: 3},
			Chunks:     []*filer_pb.FileChunk{{FileId: "3,0" + id + "637037d6", Size: 3}},
			Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)},
		}
		for k, v := range extra {
			e.Extended[k] = v
		}
		return e
	}
	versionsDir := func(latestId string) *filer_pb.Entry {
		return &filer_pb.Entry{
			Name:        "obj" + s3_constants.VersionsFolder,
			IsDirectory: true,
			Attributes:  &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte(latestId),
				s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + latestId),
			},
		}
	}
	locked := map[string][]byte{
		s3_constants.ExtObjectLockModeKey:     []byte(s3_constants.RetentionModeCompliance),
		s3_constants.ExtRetentionUntilDateKey: []byte(strconv.FormatInt(time.Now().Add(24*time.Hour).Unix(), 10)),
	}
	oldVersion := version("1", 1_700_000_000, nil)
	newVersion := version("2", 1_700_000_100, nil)
	lockedVersion := version("1", 1_700_000_000, locked)
	heldVersion := version("1", 1_700_000_000, map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)})

	cases := []struct {
		name       string
		objectLock bool
		kind       s3_lifecycle_pb.ActionKind
		target     *filer_pb.Entry
		entries    map[string]*filer_pb.Entry
		first      s3_lifecycle_pb.LifecycleDeleteOutcome
		replay     s3_lifecycle_pb.LifecycleDeleteOutcome
	}{
		{"current expiration writes one delete marker", false, s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS, oldVersion, map[string]*filer_pb.Entry{
			"/buckets/b/obj.versions":     versionsDir("1"),
			"/buckets/b/obj.versions/v_1": oldVersion,
		}, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED},
		{"noncurrent version", false, s3_lifecycle_pb.ActionKind_NONCURRENT_DAYS, oldVersion, map[string]*filer_pb.Entry{
			"/buckets/b/obj.versions":     versionsDir("2"),
			"/buckets/b/obj.versions/v_1": oldVersion,
			"/buckets/b/obj.versions/v_2": newVersion,
		}, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED},
		{"object-locked noncurrent version", true, s3_lifecycle_pb.ActionKind_NONCURRENT_DAYS, lockedVersion, map[string]*filer_pb.Entry{
			"/buckets/b/obj.versions":     versionsDir("2"),
			"/buckets/b/obj.versions/v_1": lockedVersion,
			"/buckets/b/obj.versions/v_2": newVersion,
		}, s3_lifecycle_pb.LifecycleDeleteOutcome_SKIPPED_OBJECT_LOCK, s3_lifecycle_pb.LifecycleDeleteOutcome_SKIPPED_OBJECT_LOCK},
		{"current expiration of a retained version", true, s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS, lockedVersion, map[string]*filer_pb.Entry{
			"/buckets/b/obj.versions":     versionsDir("1"),
			"/buckets/b/obj.versions/v_1": lockedVersion,
		}, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED},
		{"current expiration of a held version", true, s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS, heldVersion, map[string]*filer_pb.Entry{
			"/buckets/b/obj.versions":     versionsDir("1"),
			"/buckets/b/obj.versions/v_1": heldVersion,
		}, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			entries := map[string]*filer_pb.Entry{}
			for k, v := range c.entries {
				entries[k] = proto.Clone(v).(*filer_pb.Entry)
			}
			fake := &ambiguousPutFiler{entries: entries, apply: true}
			addr := startFakeFiler(t, fake)
			s3a := newPutTestServer(t, addr)
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			cfg := &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled}
			if c.objectLock {
				cfg.ObjectLockConfig = &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled}
			}
			s3a.bucketConfigCache.Set("b", cfg)
			s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)

			req := &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "obj",
				VersionId:        string(c.target.Extended[s3_constants.ExtVersionIdKey]),
				ActionKind:       c.kind,
				ExpectedIdentity: computeEntryIdentity(c.target),
			}
			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), req)
			require.NoError(t, err)
			require.Equal(t, c.first, resp.Outcome, resp.Reason)

			fake.mu.Lock()
			afterFirst := len(fake.entries)
			txns := fake.txnCount
			fake.mu.Unlock()

			resp, err = s3a.LifecycleDelete(s3LocalPeerCtx(), proto.Clone(req).(*s3_lifecycle_pb.LifecycleDeleteRequest))
			require.NoError(t, err)
			require.Equal(t, c.replay, resp.Outcome, resp.Reason)

			fake.mu.Lock()
			defer fake.mu.Unlock()
			require.Equal(t, txns, fake.txnCount, "the replay must not write")
			require.Len(t, fake.entries, afterFirst)
			markers := 0
			for _, e := range fake.entries {
				if string(e.Extended[s3_constants.ExtDeleteMarkerKey]) == "true" {
					markers++
				}
			}
			if c.kind == s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS {
				require.Equal(t, 1, markers, "a replayed expiration must not stack delete markers")
			} else {
				require.Zero(t, markers)
			}
			if c.objectLock {
				require.Contains(t, fake.entries, "/buckets/b/obj.versions/v_1", "a locked version must survive both attempts")
			} else if c.kind == s3_lifecycle_pb.ActionKind_NONCURRENT_DAYS {
				require.NotContains(t, fake.entries, "/buckets/b/obj.versions/v_1")
			}
		})
	}
}

func TestLifecycleDelete_UploadsKeyIsResolvedNotDeleted(t *testing.T) {
	part := &filer_pb.Entry{
		Name:       "0001_x.part",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 3}},
	}
	const partPath = "/buckets/b/.uploads/u1/0001_x.part"
	fake := &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{partPath: proto.Clone(part).(*filer_pb.Entry)}, apply: true}
	s3a := newPutTestServer(t, startFakeFiler(t, fake))

	resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
		Bucket:           "b",
		ObjectPath:       ".uploads/u1/0001_x.part",
		ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRATION_DAYS,
		ExpectedIdentity: computeEntryIdentity(part),
	})
	require.NoError(t, err)
	require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, resp.Outcome, resp.Reason)
	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Contains(t, fake.entries, partPath)
}

// A suspended delete's null marker is a .versions file, not the bare object
// the null version id names otherwise.
func TestLifecycleDelete_ExpiredNullDeleteMarkerIsRemoved(t *testing.T) {
	for _, tc := range []struct{ routed, replaced, unsettled bool }{{false, false, false}, {true, false, false}, {false, true, false}, {true, true, false}, {true, false, true}} {
		routed := tc.routed
		t.Run(fmt.Sprintf("routed=%v,replaced=%v,unsettled=%v", tc.routed, tc.replaced, tc.unsettled), func(t *testing.T) {
			marker := &filer_pb.Entry{
				Name:       "v_null",
				Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000},
				Extended: map[string][]byte{
					s3_constants.ExtVersionIdKey:    []byte("null"),
					s3_constants.ExtDeleteMarkerKey: []byte("true"),
				},
			}
			fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
				"/buckets/b/obj.versions": {
					Name:        "obj" + s3_constants.VersionsFolder,
					IsDirectory: true,
					Attributes:  &filer_pb.FuseAttributes{},
					Extended: map[string][]byte{
						s3_constants.ExtLatestVersionIdKey:       []byte("null"),
						s3_constants.ExtLatestVersionFileNameKey: []byte("v_null"),
					},
				},
				"/buckets/b/obj.versions/v_null": proto.Clone(marker).(*filer_pb.Entry),
			}}
			var txns int
			fake.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
				if req.RouteKey != "" {
					txns++
				}
			}
			newer := proto.Clone(marker).(*filer_pb.Entry)
			newer.Attributes.Mtime += 100
			if tc.replaced {
				// A suspended delete rewrites v_null after the marker was validated.
				fake.beforeLookup = func(key string) {
					if key == "/buckets/b/obj.versions" {
						fake.entries["/buckets/b/obj.versions/v_null"] = proto.Clone(newer).(*filer_pb.Entry)
					}
				}
			}
			addr := startFakeFiler(t, fake)
			s3a := newPutTestServer(t, addr)
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})
			if routed {
				s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
				s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
			}
			if tc.unsettled {
				s3a.markOwnerUnreachable(addr)
			}

			resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
				Bucket:           "b",
				ObjectPath:       "obj",
				VersionId:        "null",
				ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRED_DELETE_MARKER,
				ExpectedIdentity: computeEntryIdentity(marker),
			})
			require.NoError(t, err)
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if tc.replaced {
				require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, resp.Outcome, resp.Reason)
				require.True(t, proto.Equal(newer, fake.entries["/buckets/b/obj.versions/v_null"]), "the newer marker stays")
				return
			}
			if tc.unsettled {
				// Off the owner's lock the gateway lock would not exclude a routed suspended delete.
				require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER, resp.Outcome, resp.Reason)
				require.Contains(t, fake.entries, "/buckets/b/obj.versions/v_null")
				return
			}
			require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, resp.Outcome, resp.Reason)
			require.NotContains(t, fake.entries, "/buckets/b/obj.versions/v_null")
			require.Equal(t, routed, txns > 0, "routed delete commits on the owner")
		})
	}
}

// The walk of a bucket stops at a delete that is to be retried and starts there
// again, so a marker whose latest pointer never comes must not be retried.
func TestLifecycleDelete_ExpiredDeleteMarkerWithoutLatestPointer(t *testing.T) {
	null := &filer_pb.Entry{
		Name:       "obj",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_100, FileSize: 3},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")},
	}
	for _, tc := range []struct {
		name    string
		age     time.Duration
		null    *filer_pb.Entry
		outcome s3_lifecycle_pb.LifecycleDeleteOutcome
		gone    bool
	}{
		{"new marker", 0, nil, s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER, false},
		{"old marker", time.Hour, nil, s3_lifecycle_pb.LifecycleDeleteOutcome_DONE, true},
		{"old marker under a null version", time.Hour, null, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, false},
	} {
		for _, routed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s,routed=%v", tc.name, routed), func(t *testing.T) {
				marker := &filer_pb.Entry{
					Name:       "v_m1",
					Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Add(-tc.age).Unix()},
					Extended: map[string][]byte{
						s3_constants.ExtVersionIdKey:    []byte("m1"),
						s3_constants.ExtDeleteMarkerKey: []byte("true"),
					},
				}
				fake := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{
					"/buckets/b/obj.versions": {
						Name:        "obj" + s3_constants.VersionsFolder,
						IsDirectory: true,
						Attributes:  &filer_pb.FuseAttributes{},
						Extended:    map[string][]byte{"other": []byte("x")},
					},
					"/buckets/b/obj.versions/v_m1": proto.Clone(marker).(*filer_pb.Entry),
				}}
				if tc.null != nil {
					fake.entries["/buckets/b/obj"] = proto.Clone(tc.null).(*filer_pb.Entry)
				}
				addr := startFakeFiler(t, fake)
				s3a := newPutTestServer(t, addr)
				s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
				s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningSuspended})
				if routed {
					s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
					s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
				}

				resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
					Bucket:           "b",
					ObjectPath:       "obj",
					VersionId:        "m1",
					ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRED_DELETE_MARKER,
					ExpectedIdentity: computeEntryIdentity(marker),
				})
				require.NoError(t, err)
				require.Equal(t, tc.outcome, resp.Outcome, resp.Reason)
				fake.mu.Lock()
				defer fake.mu.Unlock()
				_, there := fake.entries["/buckets/b/obj.versions/v_m1"]
				require.Equal(t, tc.gone, !there)
			})
		}
	}
}

// The gateway's filer lags: it has the delete marker, the owner also has the
// version under it, which would be the latest again without the marker. A failed
// read of the owner a moment ago does not send the check to the gateway's filer,
// since the delete goes to the owner anyway.
func TestLifecycleDelete_ExpiredDeleteMarkerCountsTheOwnersVersions(t *testing.T) {
	marker := &filer_pb.Entry{
		Name:       "v_m1",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_100},
		Extended: map[string][]byte{
			s3_constants.ExtVersionIdKey:    []byte("m1"),
			s3_constants.ExtDeleteMarkerKey: []byte("true"),
		},
	}
	entries := func(pointer bool) map[string]*filer_pb.Entry {
		stored := map[string]*filer_pb.Entry{
			"/buckets/b/obj.versions": {
				Name:        "obj" + s3_constants.VersionsFolder,
				IsDirectory: true,
				Attributes:  &filer_pb.FuseAttributes{},
				Extended:    map[string][]byte{"other": []byte("x")},
			},
			"/buckets/b/obj.versions/v_m1": proto.Clone(marker).(*filer_pb.Entry),
		}
		if pointer {
			extended := stored["/buckets/b/obj.versions"].Extended
			extended[s3_constants.ExtLatestVersionIdKey] = []byte("m1")
			extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_m1")
		}
		return stored
	}
	version := &filer_pb.Entry{
		Name:       "v_1",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("1")},
	}
	null := &filer_pb.Entry{
		Name:       "obj",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
	}
	for _, tc := range []struct {
		path    string
		entry   *filer_pb.Entry
		pointer bool
		reason  string
	}{
		{"/buckets/b/obj.versions/v_1", version, true, "NOT_SOLE_SURVIVOR"},
		{"/buckets/b/obj", null, true, "NULL_VERSION_PRESENT"},
		{"/buckets/b/obj.versions/v_1", version, false, "NOT_SOLE_SURVIVOR"},
		{"/buckets/b/obj", null, false, "NULL_VERSION_PRESENT"},
	} {
		for _, unreachable := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s,pointer=%v,unreachable=%v", tc.reason, tc.pointer, unreachable), func(t *testing.T) {
				owner := &ambiguousPutFiler{apply: true, entries: entries(tc.pointer)}
				owner.entries[tc.path] = proto.Clone(tc.entry).(*filer_pb.Entry)
				ownerAddr := startFakeFiler(t, owner)
				s3a := newPutTestServer(t, startFakeFiler(t, &ambiguousPutFiler{
					apply:   true,
					entries: entries(tc.pointer),
					// a filer forwards the transaction to the owner of its route key
					afterTxn: func(req *filer_pb.ObjectTransactionRequest) { owner.ObjectTransaction(context.Background(), req) },
				}))
				s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
				s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
				s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, ownerAddr)
				s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{ownerAddr}, 1)
				if unreachable {
					s3a.unreachableOwners.Store(ownerAddr, time.Now().Add(time.Hour))
				}

				resp, err := s3a.LifecycleDelete(s3LocalPeerCtx(), &s3_lifecycle_pb.LifecycleDeleteRequest{
					Bucket:           "b",
					ObjectPath:       "obj",
					VersionId:        "m1",
					ActionKind:       s3_lifecycle_pb.ActionKind_EXPIRED_DELETE_MARKER,
					ExpectedIdentity: computeEntryIdentity(marker),
				})
				require.NoError(t, err)
				require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, resp.Outcome, resp.Reason)
				require.Equal(t, tc.reason, resp.Reason)
				owner.mu.Lock()
				defer owner.mu.Unlock()
				require.True(t, proto.Equal(entries(tc.pointer)["/buckets/b/obj.versions"], owner.entries["/buckets/b/obj.versions"]),
					"a pointer to the marker would hide the null version")
			})
		}
	}
}

type stalledListFiler struct {
	ambiguousPutFiler
	listing chan struct{}
}

func (f *stalledListFiler) ListEntries(_ *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	select {
	case f.listing <- struct{}{}:
	default:
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

// The worker resends a delete past its deadline, so the listing must end with it.
func TestSoleSurvivorCheckEndsWithItsRequest(t *testing.T) {
	for _, routed := range []bool{false, true} {
		t.Run(fmt.Sprintf("routed=%v", routed), func(t *testing.T) {
			filer := &stalledListFiler{listing: make(chan struct{}, 1)}
			addr := startFakeFiler(t, filer)
			s3a := newPutTestServer(t, addr)
			if routed {
				s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
				s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			answer := make(chan *s3_lifecycle_pb.LifecycleDeleteResponse, 1)
			go func() {
				resp, _ := s3a.checkSoleSurvivorMarker(ctx, "b", "obj", "m1")
				answer <- resp
			}()
			select {
			case resp := <-answer:
				select {
				case <-filer.listing:
				default:
					t.Fatalf("ended before the listing: %s", resp.GetReason())
				}
				require.Equal(t, s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER, resp.GetOutcome(), resp.GetReason())
				require.Contains(t, resp.GetReason(), codes.DeadlineExceeded.String())
			case <-time.After(10 * time.Second):
				t.Fatal("the listing outlived its request")
			}
		})
	}
}

// A null object that cannot be read may still be there. A pointer set to an older
// version would hide it from then on.
func TestLatestPointerIsNotRepairedWhileTheNullObjectCannotBeRead(t *testing.T) {
	fake := &ambiguousPutFiler{
		apply: true,
		entries: map[string]*filer_pb.Entry{
			"/buckets/b/obj": {
				Name:       "obj",
				Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_100, FileSize: 3},
				Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")},
			},
			"/buckets/b/obj.versions": {
				Name:        "obj" + s3_constants.VersionsFolder,
				IsDirectory: true,
				Attributes:  &filer_pb.FuseAttributes{},
				Extended:    map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")},
			},
			"/buckets/b/obj.versions/v_1": {
				Name:       "v_1",
				Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, FileSize: 3},
				Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("1")},
			},
		},
		lookupFailKey: "/buckets/b/obj",
		lookupErr:     status.Error(codes.Internal, "store timeout"),
	}
	s3a := newPutTestServer(t, startFakeFiler(t, fake))
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)

	_, err := s3a.getLatestObjectVersion("b", "obj")
	require.Error(t, err)
	fake.mu.Lock()
	fake.lookupErr = nil
	fake.mu.Unlock()
	latest, err := s3a.getLatestObjectVersion("b", "obj")
	require.NoError(t, err)
	require.Equal(t, "null", string(latest.Extended[s3_constants.ExtVersionIdKey]))
}
