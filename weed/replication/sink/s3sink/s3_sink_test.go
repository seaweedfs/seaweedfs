package S3Sink

import (
	"encoding/base64"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	awss3 "github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestBuildTaggingString_ShouldStripTagPrefix(t *testing.T) {
	extended := map[string][]byte{
		s3_constants.AmzObjectTaggingPrefix + "env": []byte("production"),
	}

	tagging := buildTaggingString(extended)

	if strings.Contains(tagging, s3_constants.AmzObjectTaggingPrefix) {
		t.Errorf("tagging should not contain storage prefix %q, got %q", s3_constants.AmzObjectTaggingPrefix, tagging)
	}

	parsed, err := url.ParseQuery(tagging)
	if err != nil {
		t.Fatalf("tagging should be valid URL query: %v", err)
	}
	if v := parsed.Get("env"); v != "production" {
		t.Errorf("expected tag env=production, got %q", v)
	}
}

func TestBuildTaggingString_ShouldURLEncodeValues(t *testing.T) {
	extended := map[string][]byte{
		s3_constants.AmzObjectTaggingPrefix + "path": []byte("/a/b=c&d"),
	}

	tagging := buildTaggingString(extended)

	parsed, err := url.ParseQuery(tagging)
	if err != nil {
		t.Fatalf("tagging should be valid URL query: %v", err)
	}
	if v := parsed.Get("path"); v != "/a/b=c&d" {
		t.Errorf("expected tag value /a/b=c&d after decoding, got %q", v)
	}
}

// capturePutRoundTripper records the s3manager.Uploader's PUT and replies 200
// so the SDK is satisfied without making a real network call.
type capturePutRoundTripper struct {
	uploadReq *http.Request
	requests  []string
	refusal   string // the error code of every answer
}

func (c *capturePutRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	c.requests = append(c.requests, req.Method+" "+req.URL.Path)
	if req.Method == http.MethodPut {
		c.uploadReq = req.Clone(req.Context())
	}
	if req.Body != nil {
		_, _ = io.Copy(io.Discard, req.Body)
		_ = req.Body.Close()
	}
	if c.refusal != "" {
		return &http.Response{
			StatusCode: http.StatusBadRequest,
			Body:       io.NopCloser(strings.NewReader("<Error><Code>" + c.refusal + "</Code></Error>")),
			Request:    req,
		}, nil
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader("")),
		Header:     http.Header{"ETag": []string{"\"etag\""}},
		Request:    req,
	}, nil
}

func newCapturingS3Sink(t *testing.T) (*S3Sink, *capturePutRoundTripper) {
	t.Helper()
	rt := &capturePutRoundTripper{}
	sess, err := session.NewSession(&aws.Config{
		Region:           aws.String("us-east-1"),
		Endpoint:         aws.String("https://example.invalid"),
		S3ForcePathStyle: aws.Bool(true),
		Credentials:      credentials.NewStaticCredentials("k", "s", ""),
		HTTPClient:       &http.Client{Transport: rt},
	})
	require.NoError(t, err)
	s := &S3Sink{
		conn:                awss3.New(sess),
		bucket:              "bucket",
		uploaderConcurrency: 1,
	}
	return s, rt
}

func TestS3SinkCreateEntryPassesMimeAsContentType(t *testing.T) {
	sink, rt := newCapturingS3Sink(t)
	entry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mime: "text/html"},
		Content:    []byte("<html></html>"),
	}
	require.NoError(t, sink.CreateEntry("/dir/test.html", entry, nil))

	require.NotNil(t, rt.uploadReq, "uploader should have issued a PUT")
	require.Equal(t, "text/html", rt.uploadReq.Header.Get("Content-Type"))
}

func TestS3SinkCreateEntrySkipsRemoteOnlyFile(t *testing.T) {
	sink, rt := newCapturingS3Sink(t)
	entry := &filer_pb.Entry{
		Attributes:  &filer_pb.FuseAttributes{FileSize: 4},
		RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 4},
	}
	require.NoError(t, sink.CreateEntry("/dir/file", entry, nil))
	require.Nil(t, rt.uploadReq, "an uncached remote-only file must not replace the backup")

	entry.Extended = map[string][]byte{s3_constants.SeaweedFSSSEIV: {0x01}}
	require.ErrorContains(t, sink.CreateEntry("/dir/file", entry, nil), "SSE-C")
	require.Nil(t, rt.uploadReq)
}

func TestS3SinkCreateEntryOmitsContentTypeWhenMimeMissing(t *testing.T) {
	sink, rt := newCapturingS3Sink(t)
	entry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{},
		Content:    []byte("data"),
	}
	require.NoError(t, sink.CreateEntry("/dir/test.bin", entry, nil))

	require.NotNil(t, rt.uploadReq, "uploader should have issued a PUT")
	require.Equal(t, "", rt.uploadReq.Header.Get("Content-Type"))
}

func TestS3SinkCreateEntrySendsConfiguredAcl(t *testing.T) {
	for _, acl := range []string{"", "bucket-owner-full-control"} {
		sink, rt := newCapturingS3Sink(t)
		sink.acl = acl
		entry := &filer_pb.Entry{
			Attributes: &filer_pb.FuseAttributes{},
			Content:    []byte("data"),
		}
		require.NoError(t, sink.CreateEntry("/dir/test.bin", entry, nil))

		require.NotNil(t, rt.uploadReq, "uploader should have issued a PUT")
		if acl == "" {
			require.NotContains(t, rt.uploadReq.Header, http.CanonicalHeaderKey(s3_constants.AmzCannedAcl))
			continue
		}
		require.Equal(t, acl, rt.uploadReq.Header.Get(s3_constants.AmzCannedAcl))
	}
}

func TestS3SinkCreateEntrySendsStoredHeaders(t *testing.T) {
	sent := map[string]string{
		"Cache-Control":       "max-age=60",
		"Content-Disposition": `attachment; filename="a.css"`,
		"Content-Encoding":    "gzip",
		"Content-Language":    "de",
		"Expires":             "Wed, 21 Oct 2026 07:28:00 GMT",
	}
	for name, tc := range map[string]struct {
		stored map[string]string
		want   map[string]string
	}{
		"stored headers": {stored: sent, want: sent},
		"none stored":    {},
		"one too long": {
			stored: map[string]string{"Content-Encoding": "gzip", "Content-Disposition": strings.Repeat("x", remote_storage.MaxMetadataSize-30)},
			want:   map[string]string{"Content-Encoding": "gzip"},
		},
		"unusable": {stored: map[string]string{"Content-Disposition": "a\r\nb", "Expires": "tomorrow"}},
		"not printable ASCII": {
			stored: map[string]string{"Content-Disposition": `attachment; filename="résumé.pdf"`, "Content-Language": "de"},
			want:   map[string]string{"Content-Language": "de"},
		},
		"aws-chunked kept by an old upload": {
			stored: map[string]string{"Content-Encoding": "gzip, aws-chunked"},
			want:   map[string]string{"Content-Encoding": "gzip"},
		},
		"only aws-chunked": {stored: map[string]string{"Content-Encoding": "aws-chunked"}},
		"Cache-Control a SeaweedFS PutObject refuses": {
			stored: map[string]string{"Cache-Control": "max-age=soon", "Content-Language": "de"},
			want:   map[string]string{"Content-Language": "de"},
		},
		"Expires without the Cache-Control that was left out": {
			stored: map[string]string{"Cache-Control": "no-store, max-age=soon", "Expires": "Wed, 21 Oct 2026 07:28:00 GMT"},
		},
		"legacy-cased keys": {
			stored: map[string]string{"cache-control": "max-age=60", "content-language": "de", "expires": "Wed, 21 Oct 2026 07:28:00 GMT"},
			want:   map[string]string{"Cache-Control": "max-age=60", "Content-Language": "de", "Expires": "Wed, 21 Oct 2026 07:28:00 GMT"},
		},
		"canonical key wins over a legacy-cased one": {
			stored: map[string]string{"Content-Language": "de", "content-language": "fr"},
			want:   map[string]string{"Content-Language": "de"},
		},
		"Expires without the legacy-cased Cache-Control that was left out": {
			stored: map[string]string{"cache-control": "no-store, max-age=soon", "Expires": "Wed, 21 Oct 2026 07:28:00 GMT"},
		},
		"Expires over the limit": {
			stored: map[string]string{"Content-Encoding": strings.Repeat("x", remote_storage.MaxMetadataSize-len("Content-Encoding")-20), "Expires": "Wed, 21 Oct 2026 07:28:00 GMT"},
			want:   map[string]string{"Content-Encoding": strings.Repeat("x", remote_storage.MaxMetadataSize-len("Content-Encoding")-20)},
		},
	} {
		t.Run(name, func(t *testing.T) {
			sink, rt := newCapturingS3Sink(t)
			entry := &filer_pb.Entry{
				Attributes: &filer_pb.FuseAttributes{},
				Content:    []byte("data"),
				Extended:   map[string][]byte{},
			}
			for k, v := range tc.stored {
				entry.Extended[k] = []byte(v)
			}
			require.NoError(t, sink.CreateEntry("/dir/a.css", entry, nil))
			require.NotNil(t, rt.uploadReq, "uploader should have issued a PUT")
			for header := range sent {
				require.Equal(t, tc.want[header], rt.uploadReq.Header.Get(header), header)
			}
		})
	}
}

func TestBuildTaggingString_EmptyWhenNoTags(t *testing.T) {
	extended := map[string][]byte{
		"Content-Encoding":             []byte("gzip"),
		s3_constants.AmzUserMetaMtime:  []byte("12345"),
		s3_constants.SeaweedFSSSES3Key: []byte(`{"algorithm":"AES256","encryptedDEK":"abc"}`),
	}

	tagging := buildTaggingString(extended)

	if tagging != "" {
		t.Errorf("expected empty tagging when no tag keys present, got %q", tagging)
	}
}

func TestS3SinkCreateEntryForwardsUserMetadata(t *testing.T) {
	sink, rt := newCapturingS3Sink(t)
	entry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 1700000000},
		Content:    []byte("data"),
		Extended: map[string][]byte{
			"X-Amz-Meta-Project":                        []byte("alpha"),
			"x-amz-meta-legacy-Key":                     []byte("old"),
			s3_constants.AmzObjectTaggingPrefix + "env": []byte("prod"),
			s3_constants.AmzStorageClass:                []byte("STANDARD_IA"),
			"Content-Encoding":                          []byte("gzip"),
		},
	}
	require.NoError(t, sink.CreateEntry("/dir/test.bin", entry, nil))

	require.NotNil(t, rt.uploadReq, "uploader should have issued a PUT")
	var metadata []string
	for k := range rt.uploadReq.Header {
		if strings.HasPrefix(k, s3_constants.AmzUserMetaPrefix) {
			metadata = append(metadata, k)
		}
	}
	require.ElementsMatch(t, []string{"X-Amz-Meta-Project", "X-Amz-Meta-Legacy-Key", "X-Amz-Meta-Mtime"}, metadata)
	require.Equal(t, "alpha", rt.uploadReq.Header.Get("X-Amz-Meta-Project"))
	require.Equal(t, "old", rt.uploadReq.Header.Get("X-Amz-Meta-Legacy-Key"))
	require.Equal(t, "1700000000", rt.uploadReq.Header.Get("X-Amz-Meta-Mtime"))
	require.Equal(t, "env=prod", rt.uploadReq.Header.Get("X-Amz-Tagging"))
}

func TestS3SinkCreateEntryUploadsAnArchiveAsOneObject(t *testing.T) {
	sink, rt := newCapturingS3Sink(t)
	entry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{},
		Content:    []byte("data"),
		Extended: map[string][]byte{
			s3_constants.AmzMetaSnowballAutoExtract: []byte("true"),
			"X-Amz-Meta-Project":                    []byte("alpha"),
		},
	}
	require.NoError(t, sink.CreateEntry("/dir/a.zip", entry, nil))

	require.Equal(t, []string{"PUT /bucket/dir/a.zip"}, rt.requests)
	require.Equal(t, "alpha", rt.uploadReq.Header.Get("X-Amz-Meta-Project"))
	require.Empty(t, rt.uploadReq.Header.Values(s3_constants.AmzMetaSnowballAutoExtract))
}

func TestS3SinkCreateEntryLeavesEntryExtendedUnchanged(t *testing.T) {
	sink, rt := newCapturingS3Sink(t)
	entry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 1700000000},
		Content:    []byte("data"),
	}
	require.NoError(t, sink.CreateEntry("/dir/a.bin", entry, nil))
	require.Nil(t, entry.Extended)
	require.Equal(t, "1700000000", rt.uploadReq.Header.Get("X-Amz-Meta-Mtime"))

	entry.Extended = map[string][]byte{"X-Amz-Meta-Mtime": []byte("1600000000")}
	require.NoError(t, sink.CreateEntry("/dir/b.bin", entry, nil))
	require.Equal(t, map[string][]byte{"X-Amz-Meta-Mtime": []byte("1600000000")}, entry.Extended)
	require.Equal(t, "1600000000", rt.uploadReq.Header.Get("X-Amz-Meta-Mtime"))
}

func TestS3SinkCreateEntryEncodesNonASCIIMetadata(t *testing.T) {
	sink, rt := newCapturingS3Sink(t)
	entry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{},
		Content:    []byte("data"),
		Extended: map[string][]byte{
			"X-Amz-Meta-City":  []byte("Zürich"),
			"X-Amz-Meta-Note":  []byte("line1\nline2"),
			"X-Amz-Meta-Plain": []byte("=?utf-8?q?Gen=C3=A8ve?="),
		},
	}
	require.NoError(t, sink.CreateEntry("/dir/test.bin", entry, nil))

	require.Equal(t, "=?utf-8?q?Z=C3=BCrich?=", rt.uploadReq.Header.Get("X-Amz-Meta-City"))
	require.Equal(t, "=?utf-8?q?line1=0Aline2?=", rt.uploadReq.Header.Get("X-Amz-Meta-Note"))
	require.Equal(t, "=?utf-8?q?Gen=C3=A8ve?=", rt.uploadReq.Header.Get("X-Amz-Meta-Plain"))
}

func TestS3SinkCreateEntrySkipsOversizedMetadata(t *testing.T) {
	sink, rt := newCapturingS3Sink(t)
	entry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{Mtime: 1700000000},
		Content:    []byte("data"),
		Extended: map[string][]byte{
			"X-Amz-Meta-Big": []byte(strings.Repeat("x", remote_storage.MaxMetadataSize)),
			s3_constants.AmzObjectTaggingPrefix + "env": []byte("prod"),
		},
	}
	require.NoError(t, sink.CreateEntry("/dir/big.bin", entry, nil))
	require.Equal(t, "", rt.uploadReq.Header.Get("X-Amz-Meta-Big"))
	require.Equal(t, "", rt.uploadReq.Header.Get("X-Amz-Meta-Mtime"))
	require.Equal(t, "env=prod", rt.uploadReq.Header.Get("X-Amz-Tagging"))

	entry.Extended["X-Amz-Meta-Big"] = []byte(strings.Repeat("x", remote_storage.MaxMetadataSize-len("big")-len("mtime")-len("1700000000")))
	require.NoError(t, sink.CreateEntry("/dir/fits.bin", entry, nil))
	require.Equal(t, string(entry.Extended["X-Amz-Meta-Big"]), rt.uploadReq.Header.Get("X-Amz-Meta-Big"))
	require.Equal(t, "1700000000", rt.uploadReq.Header.Get("X-Amz-Meta-Mtime"))
}

func TestS3SinkCreateEntryForwardsOnlyMd5DigestsAsContentMd5(t *testing.T) {
	digest := []byte("0123456789abcdef")
	forwarded := base64.StdEncoding.EncodeToString(digest)
	for _, sourceIsMd5 := range []bool{true, false} {
		sink, rt := newCapturingS3Sink(t)
		sink.sourceDigestIsMd5 = func() bool { return sourceIsMd5 }
		entry := &filer_pb.Entry{
			Attributes: &filer_pb.FuseAttributes{Md5: digest},
			Content:    []byte("data"),
		}
		require.NoError(t, sink.CreateEntry("/dir/test.bin", entry, nil))
		require.NotNil(t, rt.uploadReq, "uploader should have issued a PUT")
		if sourceIsMd5 {
			require.Equal(t, forwarded, rt.uploadReq.Header.Get("Content-Md5"))
		} else {
			require.NotEqual(t, forwarded, rt.uploadReq.Header.Get("Content-Md5"), "a sha256 digest must not go out as Content-MD5")
		}
	}
}

func TestS3SinkObjectsHeldByFolders(t *testing.T) {
	folder := func(mime, content string, extended ...string) *filer_pb.Entry {
		entry := &filer_pb.Entry{
			IsDirectory: true,
			Attributes:  &filer_pb.FuseAttributes{Mime: mime},
			Content:     []byte(content),
			Extended:    map[string][]byte{},
		}
		for _, k := range extended {
			entry.Extended[k] = []byte("true")
		}
		return entry
	}
	marker := folder(s3_constants.FolderMimeType, "marker")           // the key "dir/a/"
	under := folder("", "object", s3_constants.SeaweedFSPrefixObject) // "dir/a", with "dir/a/b" beside it
	plain := folder("", "")
	touched := func(entry *filer_pb.Entry) *filer_pb.Entry {
		entry = proto.Clone(entry).(*filer_pb.Entry)
		entry.Attributes.Mtime++
		return entry
	}

	remoteAt := func(etag string) *filer_pb.Entry {
		entry := folder("", "object", s3_constants.SeaweedFSPrefixObject)
		entry.RemoteEntry = &filer_pb.RemoteEntry{RemoteETag: etag, RemoteSize: 6}
		return entry
	}
	create := func(entry *filer_pb.Entry) func(*S3Sink) error {
		return func(s *S3Sink) error { return s.CreateEntry("/dir/a", entry, nil) }
	}
	remove := func(entry *filer_pb.Entry) func(*S3Sink) error {
		return func(s *S3Sink) error { return sink.DeleteEntryVersion(s, "/dir/a", entry, 0, true, false, nil) }
	}
	update := func(old, new *filer_pb.Entry) func(*S3Sink) error {
		return func(s *S3Sink) error {
			_, err := s.UpdateEntry("/dir/a", old, "/dir", new, true, nil)
			return err
		}
	}
	for name, tc := range map[string]struct {
		do   func(*S3Sink) error
		want []string
	}{
		"folder object":                  {create(marker), []string{"PUT /bucket/dir/a/"}},
		"object with keys under it":      {create(under), []string{"PUT /bucket/dir/a"}},
		"plain folder":                   {create(plain), nil},
		"delete folder object":           {remove(marker), []string{"DELETE /bucket/dir/a/"}},
		"delete object with keys under":  {remove(under), []string{"DELETE /bucket/dir/a"}},
		"delete plain folder":            {remove(plain), nil},
		"folder object removed":          {update(marker, plain), []string{"DELETE /bucket/dir/a/"}},
		"object removed beside its keys": {update(under, plain), []string{"DELETE /bucket/dir/a"}},
		"folder object rewritten":        {update(marker, folder(s3_constants.FolderMimeType, "rewritten")), []string{"PUT /bucket/dir/a/"}},
		"folder object becomes \"a\"":    {update(marker, under), []string{"PUT /bucket/dir/a", "DELETE /bucket/dir/a/"}},
		"folder object times saved":      {update(marker, touched(marker)), nil},
		"object beside its keys touched": {update(under, touched(under)), nil},
		"remote object replaced":         {update(remoteAt("old"), remoteAt("new")), []string{"PUT /bucket/dir/a"}},
	} {
		t.Run(name, func(t *testing.T) {
			s, rt := newCapturingS3Sink(t)
			require.NoError(t, tc.do(s))
			require.Equal(t, tc.want, rt.requests)
		})
	}
}

func TestS3SinkTellsATooLongKey(t *testing.T) {
	s, rt := newCapturingS3Sink(t)
	entry := &filer_pb.Entry{Content: []byte("data"), Attributes: &filer_pb.FuseAttributes{FileSize: 4}}
	rt.refusal = "KeyTooLongError"
	require.ErrorIs(t, s.CreateEntry("/a", entry, nil), filer_pb.ErrEntryNameTooLong)
	require.NoError(t, s.DeleteEntry("/a", false, true, nil))

	rt.refusal = "AccessDenied"
	err := s.CreateEntry("/a", entry, nil)
	require.Error(t, err)
	require.NotErrorIs(t, err, filer_pb.ErrEntryNameTooLong)
	require.Error(t, s.DeleteEntry("/a", false, true, nil))
}
