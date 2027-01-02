package s3api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// TestRenameSourceCandidates: AWS spells x-amz-rename-source as a bare key in
// its CLI, Java and Rust examples and as bucket/key in a second CLI example and
// the boto3 conditional one, so both readings have to survive parsing. The
// literal key leads; the bucket-qualified reading follows only when the value
// carries the request's own bucket.
func TestRenameSourceCandidates(t *testing.T) {
	tests := []struct {
		name    string
		source  string
		want    []string
		wantErr s3err.ErrorCode
	}{
		{"bare key", "source.txt", []string{"source.txt"}, s3err.ErrNone},
		{"bare key with leading slash", "/source.txt", []string{"source.txt"}, s3err.ErrNone},
		{"bare key with prefix", "dir/source.txt", []string{"dir/source.txt"}, s3err.ErrNone},
		{"bucket qualified", "/bucket/dir/key.txt", []string{"bucket/dir/key.txt", "dir/key.txt"}, s3err.ErrNone},
		{"bucket qualified without leading slash", "bucket/key.txt", []string{"bucket/key.txt", "key.txt"}, s3err.ErrNone},
		{"key whose first segment is another bucket", "other/key.txt", []string{"other/key.txt"}, s3err.ErrNone},
		{"percent encoded", "a%20b.txt", []string{"a b.txt"}, s3err.ErrNone},
		{"plus stays literal", "a+b.txt", []string{"a+b.txt"}, s3err.ErrNone},
		{"duplicate slashes collapse", "//dir//key.txt", []string{"dir/key.txt"}, s3err.ErrNone},
		{"bucket name alone is a key", "bucket", []string{"bucket"}, s3err.ErrNone},
		{"nested uploads folder stays literal", "bucket/.uploads/key.txt", []string{"bucket/.uploads/key.txt"}, s3err.ErrNone},
		{"uploads folder", ".uploads/u1/0001_p.part", nil, s3err.ErrInvalidRenameSource},
		{"bucket prefix with empty key", "bucket/", []string{"bucket/"}, s3err.ErrNone},
		{"missing header", "", nil, s3err.ErrInvalidRenameSource},
		{"parent traversal", "../other/key.txt", nil, s3err.ErrInvalidRenameSource},
		{"encoded parent traversal", "%2e%2e/other/key.txt", nil, s3err.ErrInvalidRenameSource},
		{"parent traversal behind the bucket", "/bucket/../other/key.txt", nil, s3err.ErrInvalidRenameSource},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r, err := http.NewRequest(http.MethodPut, "/bucket/dst.txt?renameObject", nil)
			require.NoError(t, err)
			if tc.source != "" {
				r.Header.Set(s3_constants.AmzRenameSource, tc.source)
			}

			candidates, errCode := renameSourceCandidates(r, "bucket")
			assert.Equal(t, tc.wantErr, errCode)
			assert.Equal(t, tc.want, candidates)
		})
	}

	t.Run("bucket named like the uploads folder", func(t *testing.T) {
		r, err := http.NewRequest(http.MethodPut, "/.uploads/dst.txt?renameObject", nil)
		require.NoError(t, err)
		r.Header.Set(s3_constants.AmzRenameSource, ".uploads/key.txt")

		candidates, errCode := renameSourceCandidates(r, ".uploads")
		assert.Equal(t, s3err.ErrNone, errCode)
		assert.Equal(t, []string{"key.txt"}, candidates)
	})
}

func TestRenameSourceConditionalHeaders(t *testing.T) {
	mtime := time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)
	entry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: mtime.Unix()},
		Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("d41d8cd98f00b204e9800998ecf8427e")},
	}

	tests := []struct {
		name   string
		header string
		value  string
		want   s3err.ErrorCode
	}{
		{"if-match hit", s3_constants.AmzRenameSourceIfMatch, `"d41d8cd98f00b204e9800998ecf8427e"`, s3err.ErrNone},
		{"if-match miss", s3_constants.AmzRenameSourceIfMatch, "0000", s3err.ErrPreconditionFailed},
		{"if-match star", s3_constants.AmzRenameSourceIfMatch, "*", s3err.ErrNone},
		{"if-none-match miss", s3_constants.AmzRenameSourceIfNoneMatch, "0000", s3err.ErrNone},
		{"if-none-match hit", s3_constants.AmzRenameSourceIfNoneMatch, "d41d8cd98f00b204e9800998ecf8427e", s3err.ErrPreconditionFailed},
		// AWS documents * on the source If-None-Match as always failing.
		{"if-none-match star", s3_constants.AmzRenameSourceIfNoneMatch, "*", s3err.ErrPreconditionFailed},
		{"modified since older", s3_constants.AmzRenameSourceIfModifiedSince, mtime.Add(-time.Hour).Format(http.TimeFormat), s3err.ErrNone},
		{"modified since newer", s3_constants.AmzRenameSourceIfModifiedSince, mtime.Add(time.Hour).Format(http.TimeFormat), s3err.ErrPreconditionFailed},
		{"unmodified since newer", s3_constants.AmzRenameSourceIfUnmodifiedSince, mtime.Add(time.Hour).Format(http.TimeFormat), s3err.ErrNone},
		{"unmodified since older", s3_constants.AmzRenameSourceIfUnmodifiedSince, mtime.Add(-time.Hour).Format(http.TimeFormat), s3err.ErrPreconditionFailed},
		{"unparsable date", s3_constants.AmzRenameSourceIfModifiedSince, "not a date", s3err.ErrInvalidRequest},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r, err := http.NewRequest(http.MethodPut, "/bucket/dst.txt?renameObject", nil)
			require.NoError(t, err)
			r.Header.Set(tc.header, tc.value)

			assert.Equal(t, tc.want, validateSourceConditionalHeaders(r, entry, renameSourceConditionalHeaders))
		})
	}

	t.Run("no headers", func(t *testing.T) {
		r, err := http.NewRequest(http.MethodPut, "/bucket/dst.txt?renameObject", nil)
		require.NoError(t, err)
		assert.Equal(t, s3err.ErrNone, validateSourceConditionalHeaders(r, entry, renameSourceConditionalHeaders))
	})
}

// TestSourceConditionalHeaderPrecedence: RFC 7232 lets an ETag precondition
// settle its own side, so the date header next to it is not evaluated. AWS
// documents the same for CopyObject: a matching x-amz-copy-source-if-match with
// a failing x-amz-copy-source-if-unmodified-since copies instead of returning 412.
func TestSourceConditionalHeaderPrecedence(t *testing.T) {
	mtime := time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)
	etag := "d41d8cd98f00b204e9800998ecf8427e"
	entry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: mtime.Unix()},
		Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte(etag)},
	}
	before := mtime.Add(-time.Hour).Format(http.TimeFormat)
	after := mtime.Add(time.Hour).Format(http.TimeFormat)

	for _, names := range []sourceConditionalHeaderNames{copySourceConditionalHeaders, renameSourceConditionalHeaders} {
		t.Run(names.ifMatch, func(t *testing.T) {
			t.Run("matched if-match outranks a failing if-unmodified-since", func(t *testing.T) {
				r, err := http.NewRequest(http.MethodPut, "/bucket/dst.txt", nil)
				require.NoError(t, err)
				r.Header.Set(names.ifMatch, etag)
				r.Header.Set(names.ifUnmodifiedSince, before)
				assert.Equal(t, s3err.ErrNone, validateSourceConditionalHeaders(r, entry, names))
			})

			t.Run("passed if-none-match outranks a failing if-modified-since", func(t *testing.T) {
				r, err := http.NewRequest(http.MethodPut, "/bucket/dst.txt", nil)
				require.NoError(t, err)
				r.Header.Set(names.ifNoneMatch, "0000")
				r.Header.Set(names.ifModifiedSince, after)
				assert.Equal(t, s3err.ErrNone, validateSourceConditionalHeaders(r, entry, names))
			})

			t.Run("a failing if-match still loses", func(t *testing.T) {
				r, err := http.NewRequest(http.MethodPut, "/bucket/dst.txt", nil)
				require.NoError(t, err)
				r.Header.Set(names.ifMatch, "0000")
				r.Header.Set(names.ifUnmodifiedSince, after)
				assert.Equal(t, s3err.ErrPreconditionFailed, validateSourceConditionalHeaders(r, entry, names))
			})
		})
	}
}

// TestRenameTokenAnswersItsOwnRetry walks the retry x-amz-client-token is there
// for: the rename commits, its response is lost, and the SDK resends the request
// unchanged. The move carries the token to the destination, so the destination
// can answer a retry that its own source no longer can.
func TestRenameTokenAnswersItsOwnRetry(t *testing.T) {
	const clientToken = "rename-token-of-this-request"
	const renameSource = "/bucket/src.txt"

	entry := &filer_pb.Entry{
		Name:     "src.txt",
		Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("d41d8cd98f00b204e9800998ecf8427e")},
	}
	require.NoError(t, markRenameToken(entry, clientToken, renameSource, "dst.txt"))

	moved := proto.Clone(entry).(*filer_pb.Entry)
	moved.Name = "dst.txt"

	assert.Equal(t, renameTokenSameRequest, classifyRenameToken(moved, clientToken, renameSource, "dst.txt"))
	assert.Equal(t, renameTokenReused, classifyRenameToken(moved, clientToken, "/bucket/other.txt", "dst.txt"))
	assert.Equal(t, renameTokenUnrelated, classifyRenameToken(moved, "rename-token-of-another-request", renameSource, "dst.txt"))
	// A copy of a renamed object carries its token along; the key it names does not.
	assert.Equal(t, renameTokenUnrelated, classifyRenameToken(moved, clientToken, renameSource, "copy.txt"))

	// The token is the gateway's own bookkeeping and must not reach a GET or HEAD.
	assert.True(t, s3_constants.IsSeaweedFSInternalHeader(s3_constants.SeaweedFSRenameToken))
}

// A reused token is refused with 400 Bad Request, matching the AWS S3
// RenameObject API documentation for IdempotencyParameterMismatch.
func TestRenameTokenReuseAnswersBadRequest(t *testing.T) {
	api := s3err.GetAPIError(s3err.ErrIdempotentParameterMismatch)
	assert.Equal(t, http.StatusBadRequest, api.HTTPStatusCode)
	assert.Equal(t, "IdempotentParameterMismatch", api.Code)
}

func TestClassifyRenameToken(t *testing.T) {
	const clientToken = "rename-token-of-this-request"
	const renameSource = "/bucket/src.txt"

	stamped := func(token renameToken) *filer_pb.Entry {
		raw, err := json.Marshal(token)
		require.NoError(t, err)
		return &filer_pb.Entry{Name: "dst.txt", Extended: map[string][]byte{s3_constants.SeaweedFSRenameToken: raw}}
	}
	live := renameToken{Token: clientToken, Source: renameSource, Dest: "dst.txt", Unix: time.Now().Unix()}

	tests := []struct {
		name        string
		dstEntry    *filer_pb.Entry
		clientToken string
		want        renameTokenVerdict
	}{
		{"nothing at the destination", nil, clientToken, renameTokenUnrelated},
		{"request without a token", stamped(live), "", renameTokenUnrelated},
		{"destination the rename never wrote", &filer_pb.Entry{Name: "dst.txt"}, clientToken, renameTokenUnrelated},
		{"another rename's token", stamped(live), "rename-token-of-another-request", renameTokenUnrelated},
		{"same request", stamped(live), clientToken, renameTokenSameRequest},
		{"token reused for another source", stamped(renameToken{Token: clientToken, Source: "/bucket/other.txt", Dest: "dst.txt", Unix: time.Now().Unix()}), clientToken, renameTokenReused},
		{"token of a rename to another key", stamped(renameToken{Token: clientToken, Source: renameSource, Dest: "elsewhere.txt", Unix: time.Now().Unix()}), clientToken, renameTokenUnrelated},
		{"expired token", stamped(renameToken{Token: clientToken, Source: renameSource, Dest: "dst.txt", Unix: time.Now().Add(-renameTokenValidity - time.Minute).Unix()}), clientToken, renameTokenUnrelated},
		{"unreadable token", &filer_pb.Entry{Name: "dst.txt", Extended: map[string][]byte{s3_constants.SeaweedFSRenameToken: []byte("{")}}, clientToken, renameTokenUnrelated},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, classifyRenameToken(tc.dstEntry, tc.clientToken, renameSource, "dst.txt"))
		})
	}
}

// TestRetryRenameDecision covers the handler's retry branch, including the
// fallthrough the classification alone cannot express: when the destination
// carries this request's token but the source is still there, the rename is
// performed rather than short-circuited.
func TestRetryRenameDecision(t *testing.T) {
	const clientToken = "rename-token-of-this-request"
	const renameSource = "/bucket/src.txt"

	stamped := func(token renameToken) *filer_pb.Entry {
		raw, err := json.Marshal(token)
		require.NoError(t, err)
		return &filer_pb.Entry{Name: "dst.txt", Extended: map[string][]byte{s3_constants.SeaweedFSRenameToken: raw}}
	}
	live := renameToken{Token: clientToken, Source: renameSource, Dest: "dst.txt", Unix: time.Now().Unix()}

	tests := []struct {
		name        string
		dstEntry    *filer_pb.Entry
		clientToken string
		srcErrCode  s3err.ErrorCode
		wantErr     s3err.ErrorCode
		wantSettled bool
	}{
		// A retry whose source is gone is answered as success.
		{"same request, source gone", stamped(live), clientToken, s3err.ErrNoSuchKey, s3err.ErrNone, true},
		// A retry whose source is back falls through: the rename proceeds.
		{"same request, source present", stamped(live), clientToken, s3err.ErrNone, s3err.ErrNone, false},
		// A reused token is refused regardless of source state.
		{"reused token, source gone", stamped(renameToken{Token: clientToken, Source: "/bucket/other.txt", Dest: "dst.txt", Unix: time.Now().Unix()}), clientToken, s3err.ErrNoSuchKey, s3err.ErrIdempotentParameterMismatch, true},
		{"reused token, source present", stamped(renameToken{Token: clientToken, Source: "/bucket/other.txt", Dest: "dst.txt", Unix: time.Now().Unix()}), clientToken, s3err.ErrNone, s3err.ErrIdempotentParameterMismatch, true},
		// An unrelated destination falls through to the ordinary rename path.
		{"unrelated, source gone", nil, clientToken, s3err.ErrNoSuchKey, s3err.ErrNone, false},
		{"unrelated, source present", nil, clientToken, s3err.ErrNone, s3err.ErrNone, false},
		// A request without a token is never settled by the retry path.
		{"no token, destination stamped", stamped(live), "", s3err.ErrNoSuchKey, s3err.ErrNone, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			errCode, settled := retryRenameDecision(tc.dstEntry, tc.clientToken, renameSource, "dst.txt", tc.srcErrCode)
			assert.Equal(t, tc.wantSettled, settled)
			assert.Equal(t, tc.wantErr, errCode)
		})
	}
}

// TestRouting_RenameObject pins PUT /bucket/key?renameObject to the RenameObject
// route rather than the plain PutObject one that would otherwise match it.
func TestRouting_RenameObject(t *testing.T) {
	router := mux.NewRouter()
	setupRoutingTestServer(t).registerRouter(router)

	req, err := http.NewRequest(http.MethodPut, "http://localhost/bucket/dst.txt?renameObject", nil)
	require.NoError(t, err)
	req.Header.Set(s3_constants.AmzRenameSource, "/bucket/src.txt")

	var match mux.RouteMatch
	require.True(t, router.Match(req, &match), "no route matched")

	queries, err := match.Route.GetQueriesTemplates()
	require.NoError(t, err)
	assert.Equal(t, []string{"renameObject="}, queries)
}

// A key that others are nested under is renamed by a copy of its data. The
// chunks of a large object are in manifests, which are not data themselves, and
// they may overlap when the object was written through a mount.
func TestRenameKeyHoldingNestedKeysCopiesTheObject(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerImpl := &ambiguousPutFiler{volume: volume, apply: true, entries: map[string]*filer_pb.Entry{}}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))
	util_http.InitGlobalHttpClient()

	volume.stored["3,6500000001"] = []byte("newer")
	volume.stored["3,6600000001"] = []byte("older")
	held := []*filer_pb.FileChunk{
		{FileId: "3,6500000001", Offset: 0, Size: 5, ModifiedTsNs: 20},
		{FileId: "3,6600000001", Offset: 3, Size: 5, ModifiedTsNs: 10},
	}
	filer_pb.BeforeEntrySerialization(held)
	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: held})
	require.NoError(t, err)
	volume.stored["3,6700000001"] = manifest

	src := &filer_pb.Entry{
		Name:       "src",
		Attributes: &filer_pb.FuseAttributes{FileSize: 8},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,6700000001", Size: 8, IsChunkManifest: true}},
	}
	require.Equal(t, s3err.ErrNone, s3a.renameKeyHoldingNestedKeys(t.Context(), "b", "src", "dst", src, cloneProtoEntry(src)))

	dst := filerImpl.entries["/buckets/b/dst"]
	require.Len(t, dst.GetChunks(), len(held))
	volume.mu.Lock()
	defer volume.mu.Unlock()
	for i, data := range []string{"newer", "older"} {
		fid := dst.Chunks[i].Fid
		require.Contains(t, string(volume.stored[fmt.Sprintf("3,%016x%08x", fid.FileKey, fid.Cookie)]), data)
	}
	require.Greater(t, dst.Chunks[0].ModifiedTsNs, dst.Chunks[1].ModifiedTsNs)
}

// The filer may have stored the destination when its create fails or its answer is
// lost: the create is not sent to the next filer, and the copied chunks are only
// deleted when the filer refused the create.
func TestRenameKeyHoldingNestedKeysFailedCreate(t *testing.T) {
	util_http.InitGlobalHttpClient()
	lost := status.Error(codes.Unavailable, "error reading from server: EOF")
	newer := &filer_pb.Entry{Name: "dst", Chunks: []*filer_pb.FileChunk{{FileId: "3,00000000000000bb0000000b", Size: 11}}}
	for _, tc := range []struct {
		name      string
		createErr error
		respError string
		respCode  filer_pb.FilerError
		apply     bool
		ownStores bool
		supersede *filer_pb.Entry
		want      s3err.ErrorCode
		deleted   int
	}{
		{"stored", lost, "", 0, true, false, nil, s3err.ErrServiceUnavailable, 0},
		{"replaced since", lost, "", 0, true, false, newer, s3err.ErrServiceUnavailable, 0},
		{"unknown to the next filer", lost, "", 0, true, true, nil, s3err.ErrServiceUnavailable, 0},
		{"stored without its parent", nil, "mkdir /buckets/b: failed", 0, true, true, nil, s3err.ErrInternalError, 0},
		{"refused", nil, "entry name too long", filer_pb.FilerError_ENTRY_NAME_TOO_LONG, false, false, nil, s3err.ErrKeyTooLongError, 1},
		{"bucket made again", nil, filer_pb.ErrBucketDeleted.Error(), filer_pb.FilerError_BUCKET_DELETED, false, false, nil, s3err.ErrNoSuchBucket, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			volume := startFakeVolumeServer(t)
			volume.stored["3,6500000001"] = []byte("hello")
			first := &ambiguousPutFiler{
				volume:    volume,
				entries:   map[string]*filer_pb.Entry{},
				apply:     tc.apply,
				supersede: tc.supersede,
				createErr: tc.createErr,
				respError: tc.respError,
				respCode:  tc.respCode,
			}
			next := first
			if tc.ownStores {
				next = &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{}, apply: true}
			}
			s3a := newPutTestServer(t, startFakeFiler(t, first), startFakeFiler(t, next))
			src := &filer_pb.Entry{
				Name:       "src",
				Attributes: &filer_pb.FuseAttributes{FileSize: 5},
				Chunks:     []*filer_pb.FileChunk{{FileId: "3,6500000001", Size: 5}},
			}
			require.Equal(t, tc.want, s3a.renameKeyHoldingNestedKeys(t.Context(), "b", "src", "dst", src, cloneProtoEntry(src)))
			require.Len(t, first.conds, 1, "the create was sent again")
			if tc.ownStores {
				require.Empty(t, next.conds, "the create was sent to the next filer")
			}
			if tc.supersede != nil {
				require.Same(t, tc.supersede, first.entries["/buckets/b/dst"])
			}
			require.Len(t, volume.deleted(), tc.deleted)
		})
	}
}

// The object keeps its version id when it is renamed, so it does not get a name that
// version files have.
func TestRenameToTheNameOfAVersionFile(t *testing.T) {
	const named = "k.versions/v_400000000000000100000000000000ab"
	for to, want := range map[string]int{
		named:                  http.StatusForbidden,
		"k.versions/v_null":    http.StatusForbidden,
		"k.versions/v_literal": http.StatusOK,
		"k.versions/x":         http.StatusOK,
		"k/v_null":             http.StatusOK,
	} {
		filer := newStampingFiler(t)
		s3a := newPutTestServer(t, startFakeFiler(t, filer))
		filer.entries["/buckets/b/src"] = &filer_pb.Entry{Name: "src", Attributes: &filer_pb.FuseAttributes{}}
		require.Equal(t, want, renameObject(s3a, "src", to), to)
		require.Equal(t, want == http.StatusOK, filer.entries["/buckets/b/"+to] != nil, to)
		require.Equal(t, want == http.StatusOK, filer.entries["/buckets/b/src"] == nil, to)
	}
}

func renameObject(s3a *S3ApiServer, from, to string) int {
	r := objectRequest(http.MethodPut, to, "renameObject", "")
	r.Header.Set(s3_constants.AmzRenameSource, from)
	r.Header.Set(s3_constants.AmzClientToken, "token")
	w := httptest.NewRecorder()
	s3a.RenameObjectHandler(w, r)
	return w.Code
}

// The source of a rename that other keys are in the way of is only removed as it was
// copied. What is written to it meanwhile stays, and the next rename moves that.
func TestRenameKeepsASourceWrittenMeanwhile(t *testing.T) {
	util_http.InitGlobalHttpClient()
	const from, to = "/buckets/b/src", "/buckets/b/dst"
	for _, belowSource := range []bool{true, false} {
		for _, gone := range []bool{true, false} {
			t.Run(fmt.Sprintf("belowSource=%v gone=%v", belowSource, gone), func(t *testing.T) {
				filer := newStampingFiler(t)
				s3a := newPutTestServer(t, startFakeFiler(t, filer))
				object := func(content string) *filer_pb.Entry {
					entry := &filer_pb.Entry{Name: "src", IsDirectory: belowSource, Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(content))},
						Content: []byte(content), Extended: map[string][]byte{s3_constants.ExtETagKey: []byte(content)}}
					if belowSource {
						entry.MarkPrefixObject()
					}
					return entry
				}
				filer.entries[from] = object("first")
				if belowSource {
					filer.entries[from+"/x"] = &filer_pb.Entry{Name: "x", Attributes: &filer_pb.FuseAttributes{}}
				} else {
					filer.entries[to] = &filer_pb.Entry{Name: "dst", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
					filer.entries[to+"/x"] = &filer_pb.Entry{Name: "x", Attributes: &filer_pb.FuseAttributes{}}
				}
				filer.beforeCreate = func() {
					filer.beforeCreate = nil
					if filer.entries[from] = object("newer"); gone {
						delete(filer.entries, from)
					}
				}
				if gone {
					require.Equal(t, http.StatusOK, renameObject(s3a, "src", "dst"))
					require.Equal(t, "first", string(filer.entries[to].Content))
					return
				}
				require.Equal(t, http.StatusConflict, renameObject(s3a, "src", "dst"))
				require.Equal(t, "newer", string(filer.entries[from].GetContent()))
				require.Equal(t, http.StatusOK, renameObject(s3a, "src", "dst"))
				require.Equal(t, "newer", string(filer.entries[to].Content))
				require.Empty(t, filer.entries[from].GetContent())
				require.Equal(t, belowSource, filer.entries[from] != nil)
			})
		}
	}
}

// The copy a rename makes beside nested keys is a file of its own, not a name of the
// source's hard link.
func TestRenameBesideNestedKeysLeavesTheHardLink(t *testing.T) {
	filer := newStampingFiler(t)
	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	filer.entries["/buckets/b/src"] = &filer_pb.Entry{Name: "src", Attributes: &filer_pb.FuseAttributes{FileSize: 6}, Content: []byte("linked"),
		HardLinkId: []byte("0123456789abcdef\x01"), HardLinkCounter: 2}
	filer.entries["/buckets/b/dst"] = &filer_pb.Entry{Name: "dst", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}

	require.Equal(t, http.StatusOK, renameObject(s3a, "src", "dst"))
	require.NotContains(t, filer.entries, "/buckets/b/src")
	dst := filer.entries["/buckets/b/dst"]
	require.Equal(t, "linked", string(dst.Content))
	require.Empty(t, dst.HardLinkId)
	require.Zero(t, dst.HardLinkCounter)
}

// An object whose body is only on the remote has nothing to copy to the new key. One
// that is cached is copied, and the new key has no remote object yet.
func TestRenameBesideNestedKeysInARemoteMount(t *testing.T) {
	util_http.InitGlobalHttpClient()
	for _, belowSource := range []bool{true, false} {
		for _, local := range []bool{true, false} {
			t.Run(fmt.Sprintf("belowSource=%v local=%v", belowSource, local), func(t *testing.T) {
				filer := newStampingFiler(t)
				s3a := newPutTestServer(t, startFakeFiler(t, filer))
				src := &filer_pb.Entry{Name: "src", IsDirectory: belowSource, Attributes: &filer_pb.FuseAttributes{FileSize: 5},
					RemoteEntry: &filer_pb.RemoteEntry{StorageName: "cloud", RemoteSize: 5}}
				if belowSource {
					src.MarkPrefixObject()
				} else {
					filer.entries["/buckets/b/dst"] = &filer_pb.Entry{Name: "dst", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
				}
				if local {
					src.Content = []byte("local")
					src.MarkRemoteCut()
				}
				filer.entries["/buckets/b/src"] = src

				if !local {
					require.Equal(t, http.StatusNotImplemented, renameObject(s3a, "src", "dst"))
					require.EqualValues(t, 5, filer.entries["/buckets/b/src"].GetRemoteEntry().GetRemoteSize())
					require.Nil(t, filer.entries["/buckets/b/dst"].GetRemoteEntry())
					return
				}
				require.Equal(t, http.StatusOK, renameObject(s3a, "src", "dst"))
				require.Equal(t, "local", string(filer.entries["/buckets/b/dst"].Content))
				require.Nil(t, filer.entries["/buckets/b/dst"].RemoteEntry)
			})
		}
	}
}

// A folder that loses its object to a delete has no remote entry any more, by which the
// filer deletes the remote object. A rename leaves it one: the remote object stays.
func TestRemoteEntryOfAFolderThatLosesItsObject(t *testing.T) {
	mounts, err := proto.Marshal(&remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{
		"/buckets/mounted": {Name: "cloud", Bucket: "origin", Path: "/"},
	}})
	require.NoError(t, err)
	for _, tc := range []struct {
		name, bucket     string
		uploaded, rename bool
		want             string
	}{
		{name: "deleted", bucket: "mounted", uploaded: true},
		{name: "renamed", bucket: "mounted", uploaded: true, rename: true, want: "cloud"},
		{name: "renamed, written since the upload", bucket: "mounted", rename: true, want: "cloud"},
		{name: "renamed, no mount", bucket: "b", rename: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := newStampingFiler(t)
			s3a := newPutTestServer(t, startFakeFiler(t, fake))
			fake.entries[filer.DirectoryEtcRemote+"/"+filer.REMOTE_STORAGE_MOUNT_FILE] = &filer_pb.Entry{Name: filer.REMOTE_STORAGE_MOUNT_FILE, Content: mounts}
			src := &filer_pb.Entry{Name: "src", Attributes: &filer_pb.FuseAttributes{FileSize: 5}, Content: []byte("local")}
			if tc.uploaded {
				src.RemoteEntry = &filer_pb.RemoteEntry{StorageName: "cloud", RemoteSize: 5}
			}
			src.MarkPrefixObject()
			dir := "/buckets/" + tc.bucket
			fake.entries[dir+"/src"] = cloneProtoEntry(src)
			fake.entries[dir+"/src/x"] = &filer_pb.Entry{Name: "x", Attributes: &filer_pb.FuseAttributes{}}
			if tc.rename {
				require.NoError(t, s3a.removeRenamedSource(tc.bucket, "src", src))
			} else {
				require.NoError(t, s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
					return demoteDirectoryMarkerToImplicitDirectory(context.Background(), client, dir, "src")
				}))
			}
			folder := fake.entries[dir+"/src"]
			require.NotNil(t, folder)
			require.False(t, folder.IsDirectoryKeyObject())
			require.Equal(t, tc.want != "", folder.RemoteEntry != nil)
			require.Equal(t, tc.want, folder.GetRemoteEntry().GetStorageName())
		})
	}
}

// A source that its write owner does not have yet is removed from the default filer.
func TestRenameRemovesASourceTheOwnerMisses(t *testing.T) {
	gateway, owner := newStampingFiler(t), newStampingFiler(t)
	gatewayAddr, ownerAddr := startFakeFiler(t, gateway), startFakeFiler(t, owner)
	s3a := newPutTestServer(t, gatewayAddr)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, gatewayAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{gatewayAddr, ownerAddr}, 1)
	src := ""
	for i := 0; i < 1000 && src == ""; i++ {
		if key := fmt.Sprintf("src%d", i); s3a.routableWriteOwner("b", key) == ownerAddr {
			src = key
		}
	}
	require.NotEmpty(t, src)
	stored := &filer_pb.Entry{Name: src, Attributes: &filer_pb.FuseAttributes{}, Content: []byte("x")}
	newer := &filer_pb.Entry{Name: src, Attributes: &filer_pb.FuseAttributes{}, Content: []byte("newer")}

	gateway.entries["/buckets/b/"+src] = cloneProtoEntry(stored)
	require.NoError(t, s3a.removeRenamedSource("b", src, stored))
	require.NotContains(t, gateway.entries, "/buckets/b/"+src)

	gateway.entries["/buckets/b/"+src] = cloneProtoEntry(stored)
	owner.entries["/buckets/b/"+src] = newer
	require.ErrorIs(t, s3a.removeRenamedSource("b", src, stored), errDirectoryMarkerChanged)
	require.Contains(t, owner.entries, "/buckets/b/"+src)
	require.Contains(t, gateway.entries, "/buckets/b/"+src)
}

// renameRefusingFiler refuses a rename as the filer does when the target's
// storage rule would refuse a create.
type renameRefusingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	refused error
}

func (f *renameRefusingFiler) AtomicRenameEntry(_ context.Context, req *filer_pb.AtomicRenameEntryRequest) (*filer_pb.AtomicRenameEntryResponse, error) {
	return nil, status.Errorf(codes.FailedPrecondition, "%s/%s: %v", req.NewDirectory, req.NewName, f.refused)
}

// A rename the destination's rule refuses answers as a PUT there would.
func TestRenameObjectRefusedByTheStorageRule(t *testing.T) {
	for _, tc := range []struct {
		refused error
		want    s3err.ErrorCode
	}{
		{filer_pb.ErrReadOnly, s3err.ErrAccessDenied},
		{filer_pb.ErrEntryNameTooLong, s3err.ErrKeyTooLongError},
	} {
		s3a := newPutTestServer(t, startFakeFiler(t, &renameRefusingFiler{refused: tc.refused}))
		got := s3a.renameObjectEntry(context.Background(), "b", "src", "dst", &filer_pb.Entry{Name: "src"}, nil)
		if got != tc.want {
			t.Errorf("rename refused with %v: %v, want %v", tc.refused, s3err.GetAPIError(got).Code, s3err.GetAPIError(tc.want).Code)
		}
	}
}

// nestedKeyFiler gets a key nested under the source or the destination of a rename
// before the rename arrives.
type nestedKeyFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	underSource bool
	renames     atomic.Int32
}

func (f *nestedKeyFiler) AtomicRenameEntry(_ context.Context, req *filer_pb.AtomicRenameEntryRequest) (*filer_pb.AtomicRenameEntryResponse, error) {
	f.renames.Add(1)
	if !f.underSource {
		return nil, fmt.Errorf("move error: %s/%s: %w", req.NewDirectory, req.NewName, filer_pb.ErrExistingIsDirectory)
	}
	if req.FailIfSourceIsDirectory {
		return nil, status.Errorf(codes.FailedPrecondition, "%s/%s: %v", req.OldDirectory, req.OldName, filer_pb.ErrExistingIsDirectory)
	}
	return &filer_pb.AtomicRenameEntryResponse{}, nil
}

// A rename moves one object. It is not made when a key was nested under either of
// its keys in the meantime, and another filer, which may not know yet, is not asked.
func TestRenameObjectConflictsWithANewNestedKey(t *testing.T) {
	for _, underSource := range []bool{true, false} {
		t.Run(fmt.Sprintf("underSource=%v", underSource), func(t *testing.T) {
			first, second := &nestedKeyFiler{underSource: underSource}, &nestedKeyFiler{underSource: underSource}
			s3a := newPutTestServer(t, startFakeFiler(t, first), startFakeFiler(t, second))
			got := s3a.renameObjectEntry(t.Context(), "b", "src", "dst", &filer_pb.Entry{Name: "src"}, nil)
			assert.Equal(t, s3err.ErrConditionalRequestConflict, got)
			assert.EqualValues(t, 1, first.renames.Load()+second.renames.Load())
		})
	}
}
