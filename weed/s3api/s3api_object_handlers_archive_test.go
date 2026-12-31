package s3api

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newArchiveTestServer(t *testing.T, objects map[string][]byte) (*S3ApiServer, *ambiguousPutFiler) {
	t.Helper()
	s3a, filerImpl := newExtractTestServer(t)
	s3a.archives = newArchiveCache(archiveCacheBytes)
	s3a.readerCache = filer.NewReaderCache(8, (*chunk_cache.TieredChunkCache)(nil), s3a.filerClient.GetLookupFileIdFunction(), s3a.filerClient, nil)
	for key, body := range objects {
		storeArchiveTestObject(filerImpl, key, body)
	}
	return s3a, filerImpl
}

// storeArchiveTestObject stores an object in chunks of 100 bytes.
func storeArchiveTestObject(f *ambiguousPutFiler, key string, body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.volume.mu.Lock()
	defer f.volume.mu.Unlock()
	entry := &filer_pb.Entry{
		Name:       path.Base(key),
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(body)), Mtime: 1700000000},
		Extended:   map[string][]byte{s3_constants.ExtETagKey: fmt.Appendf(nil, "%x", md5.Sum(body))},
	}
	for offset := 0; offset < len(body); offset += 100 {
		chunk := body[offset:min(offset+100, len(body))]
		f.nextKey++
		fid := fmt.Sprintf("3,%02x00000001", f.nextKey)
		f.volume.stored[fid] = chunk
		entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{FileId: fid, Offset: int64(offset), Size: uint64(len(chunk)), ModifiedTsNs: 1})
	}
	f.entries["/buckets/b/"+key] = entry
}

func readArchiveKey(s3a *S3ApiServer, method, key string, header map[string]string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, "/b/"+key+"?extract=zip", nil)
	for name, value := range header {
		r.Header.Set(name, value)
	}
	r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": key})
	w := httptest.NewRecorder()
	if method == http.MethodHead {
		s3a.HeadObjectHandler(w, r)
	} else {
		s3a.GetObjectHandler(w, r)
	}
	return w
}

func TestSplitArchiveKey(t *testing.T) {
	for key, want := range map[string][2]string{
		"a.zip/b.txt":           {"a.zip", "b.txt"},
		"d/a.ZIP/e/b.txt":       {"d/a.ZIP", "e/b.txt"},
		"a.zip/b.zip/c":         {"a.zip", "b.zip/c"},
		"a.zip/":                {"a.zip", ""},
		"a.zip":                 {},
		"a.zipped/b":            {},
		"d/.zip/b":              {},
		"plain/key/with/no.zip": {},
	} {
		archive, member, found := splitArchiveKey(key)
		if archive != want[0] || member != want[1] || found != (want[0] != "") {
			t.Errorf("splitArchiveKey(%q) = %q, %q, %v", key, archive, member, found)
		}
	}
}

func TestGetArchiveMember(t *testing.T) {
	s3a, filerImpl := newArchiveTestServer(t, map[string][]byte{
		"d/a.zip":            makeZipArchive(t, map[string]string{"img/a.png": "0123456789", "stored.txt": "in the zip", "empty": ""}),
		"d/a.zip/stored.txt": []byte("an object"),
		"bad.zip":            []byte("not a zip"),
	})

	get := readArchiveKey(s3a, http.MethodGet, "d/a.zip/img/a.png", nil)
	if get.Code != http.StatusOK || get.Body.String() != "0123456789" {
		t.Fatalf("GET = %d %q", get.Code, get.Body)
	}
	if got := get.Header().Get("Content-Type"); got != "image/png" {
		t.Errorf("Content-Type = %q", got)
	}
	etag := get.Header().Get("ETag")

	head := readArchiveKey(s3a, http.MethodHead, "d/a.zip/img/a.png", nil)
	if head.Code != http.StatusOK || head.Body.Len() != 0 || head.Header().Get("Content-Length") != "10" || head.Header().Get("ETag") != etag {
		t.Errorf("HEAD = %d %v", head.Code, head.Header())
	}

	for _, tc := range []struct {
		name, key string
		header    map[string]string
		status    int
		body      string
	}{
		{"range", "d/a.zip/img/a.png", map[string]string{"Range": "bytes=3-5"}, http.StatusPartialContent, "345"},
		{"suffix range", "d/a.zip/img/a.png", map[string]string{"Range": "bytes=-2"}, http.StatusPartialContent, "89"},
		{"range past the end", "d/a.zip/img/a.png", map[string]string{"Range": "bytes=10-"}, http.StatusRequestedRangeNotSatisfiable, ""},
		{"not modified", "d/a.zip/img/a.png", map[string]string{"If-None-Match": etag}, http.StatusNotModified, ""},
		{"precondition", "d/a.zip/img/a.png", map[string]string{"If-Match": `"x"`}, http.StatusPreconditionFailed, ""},
		{"empty member", "d/a.zip/empty", nil, http.StatusOK, ""},
		{"a stored object comes first", "d/a.zip/stored.txt", nil, http.StatusOK, "an object"},
		{"no member", "d/a.zip/none", nil, http.StatusNotFound, ""},
		{"a directory", "d/a.zip/img", nil, http.StatusNotFound, ""},
		{"no archive", "d/b.zip/img/a.png", nil, http.StatusNotFound, ""},
		{"not an archive", "bad.zip/a", nil, http.StatusNotFound, ""},
	} {
		got := readArchiveKey(s3a, http.MethodGet, tc.key, tc.header)
		if got.Code != tc.status || (tc.status < 300 && got.Body.String() != tc.body) {
			t.Errorf("%s: %d %q, want %d %q", tc.name, got.Code, got.Body, tc.status, tc.body)
		}
	}

	// An overwritten archive is read anew.
	storeArchiveTestObject(filerImpl, "d/a.zip", makeZipArchive(t, map[string]string{"img/a.png": "replaced"}))
	get = readArchiveKey(s3a, http.MethodGet, "d/a.zip/img/a.png", nil)
	if get.Body.String() != "replaced" || get.Header().Get("ETag") == etag {
		t.Errorf("after an overwrite: %q, ETag %s", get.Body, get.Header().Get("ETag"))
	}

	filerImpl.mu.Lock()
	filerImpl.entries["/buckets/b/d/a.zip"].Extended[s3_constants.AmzServerSideEncryption] = []byte("AES256")
	filerImpl.mu.Unlock()
	if got := readArchiveKey(s3a, http.MethodGet, "d/a.zip/img/a.png", nil); got.Code != http.StatusNotImplemented {
		t.Errorf("an encrypted archive: %d, want 501", got.Code)
	}
}

// Without extract=zip a key below an archive is missing, as on AWS.
func TestArchiveIsReadOnlyIfAsked(t *testing.T) {
	s3a, f := newArchiveTestServer(t, map[string][]byte{"a.zip": makeZipArchive(t, map[string]string{"x": "1"})})
	f.mu.Lock()
	f.entries["/buckets/b"] = &filer_pb.Entry{Name: "b", IsDirectory: true}
	f.mu.Unlock()
	for _, tc := range []struct {
		query, header string
		status, keys  int
	}{
		{"", "", http.StatusNotFound, 0},
		{"extract=tar", "", http.StatusNotFound, 0},
		{"extract=zip", "", http.StatusOK, 1},
		{"", "zip", http.StatusOK, 1},
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			r := httptest.NewRequest(method, "/b/a.zip/x?"+tc.query, nil)
			r.Header.Set(s3_constants.SeaweedFSExtract, tc.header)
			r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "a.zip/x"})
			w := httptest.NewRecorder()
			if method == http.MethodHead {
				s3a.HeadObjectHandler(w, r)
			} else {
				s3a.GetObjectHandler(w, r)
			}
			if w.Code != tc.status {
				t.Errorf("%s ?%s, header %q: %d, want %d", method, tc.query, tc.header, w.Code, tc.status)
			}
		}
		for version, handler := range map[string]http.HandlerFunc{"1": s3a.ListObjectsV1Handler, "2": s3a.ListObjectsV2Handler} {
			r := httptest.NewRequest(http.MethodGet, "/b?list-type="+version+"&prefix=a.zip/&"+tc.query, nil)
			r.Header.Set(s3_constants.SeaweedFSExtract, tc.header)
			r = mux.SetURLVars(r, map[string]string{"bucket": "b"})
			w := httptest.NewRecorder()
			handler(w, r)
			if got := strings.Count(w.Body.String(), "<Key>"); w.Code != http.StatusOK || got != tc.keys {
				t.Errorf("listing V%s ?%s, header %q: %d with %d keys, want %d", version, tc.query, tc.header, w.Code, got, tc.keys)
			}
		}
	}
}

// The route authorizes the key of the member. That must not open an archive
// the caller cannot read.
func TestArchiveMemberNeedsReadOfArchive(t *testing.T) {
	s3a, _ := newArchiveTestServer(t, map[string][]byte{"a.zip": makeZipArchive(t, map[string]string{"x": "secret"})})
	s3a.iam.isAuthEnabled = true
	for _, tc := range []struct {
		name     string
		identity *Identity
		status   int
	}{
		{"members only", &Identity{Name: "m", Actions: []Action{"Read:b/a.zip/*"}}, http.StatusNotFound},
		{"archive too", &Identity{Name: "a", Actions: []Action{"Read:b/a.zip*"}}, http.StatusOK},
	} {
		r := httptest.NewRequest(http.MethodGet, "/b/a.zip/x?extract=zip", nil)
		r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=k")
		r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "a.zip/x"})
		r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), tc.identity))
		w := httptest.NewRecorder()
		if handled := s3a.serveArchiveMember(w, r, "b", "a.zip/x"); handled != (tc.status == http.StatusOK) {
			t.Errorf("%s: handled = %v, %d %q", tc.name, handled, w.Code, w.Body)
		}
	}
}

// The route leaves the authorization of an anonymous read to the handler.
func TestAnonymousReadOfArchiveMemberNeedsBothKeys(t *testing.T) {
	s3a, _ := newArchiveTestServer(t, map[string][]byte{
		"a.zip": makeZipArchive(t, map[string]string{"pub/x": "public", "secret/x": "secret"}),
	})
	s3a.iam.isAuthEnabled = true
	for _, tc := range []struct{ name, statements, key, body string }{
		{"allowed", `{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/a.zip*"}`, "a.zip/pub/x", "public"},
		{"member denied", `{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/a.zip*"},
			{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/a.zip/secret/*"}`, "a.zip/secret/x", ""},
		{"member not allowed", `{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/a.zip"}`, "a.zip/pub/x", ""},
		{"archive not allowed", `{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/a.zip/*"}`, "a.zip/pub/x", ""},
	} {
		s3a.policyEngine = NewBucketPolicyEngine()
		if err := s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[`+tc.statements+`]}`); err != nil {
			t.Fatal(err)
		}
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			r := mux.SetURLVars(httptest.NewRequest(method, "/b/"+tc.key+"?extract=zip", nil), map[string]string{"bucket": "b", "object": tc.key})
			w := httptest.NewRecorder()
			handler := s3a.GetObjectHandler
			if method == http.MethodHead {
				handler = s3a.HeadObjectHandler
			}
			s3a.AuthWithPublicRead(handler, s3_constants.ACTION_READ)(w, r)
			if allowed := w.Code == http.StatusOK; allowed != (tc.body != "") || (allowed && method == http.MethodGet && w.Body.String() != tc.body) {
				t.Errorf("%s: %s = %d %q", tc.name, method, w.Code, w.Body)
			}
		}
	}
}

// The ACL of a public archive names callers with credentials too, unless the
// permission boundary of theirs leaves the archive out.
func TestSignedReadOfPublicArchiveMember(t *testing.T) {
	s3a, f := signedArchiveServer(t, `{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::another-bucket/*"}`)
	f.mu.Lock()
	f.entries["/buckets/"+identityTagBucket+"/a.zip"].Extended[s3_constants.ExtAmzAclKey] = anonymousReadGrant("READ")
	f.mu.Unlock()
	reader := s3a.iam.lookupByIdentityName("reader")
	for _, tc := range []struct {
		name     string
		boundary []Action
		allowed  bool
	}{
		{"no boundary", nil, true},
		{"boundary with the archive", []Action{"Read:" + identityTagBucket + "/a.zip*"}, true},
		{"boundary with the member only", []Action{"Read:" + identityTagBucket + "/a.zip/*"}, false},
		{"boundary without reads", []Action{s3_constants.ACTION_WRITE}, false},
	} {
		reader.permissionBoundary = tc.boundary
		w := httptest.NewRecorder()
		s3a.AuthWithPublicRead(s3a.GetObjectHandler, s3_constants.ACTION_READ)(w, identityTagRequest(t, http.MethodGet, "a.zip/x?extract=zip"))
		if (w.Code == http.StatusOK) != tc.allowed || tc.allowed && w.Body.String() != "1" {
			t.Errorf("%s: %d %q", tc.name, w.Code, w.Body)
		}
	}
}

func TestListInsideArchive(t *testing.T) {
	s3a, filerImpl := newArchiveTestServer(t, map[string][]byte{
		"a.zip": makeZipArchive(t, map[string]string{"1": "x", "d/1": "x", "d/2": "xy", "d/s/3": "x", "e/1": "x", "z z": "x"}),
	})
	filerImpl.mu.Lock()
	filerImpl.entries["/buckets/b"] = &filer_pb.Entry{Name: "b", IsDirectory: true}
	filerImpl.mu.Unlock()
	list := func(query string) (keys []string, result ListBucketResultV2) {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/b?list-type=2&extract=zip&"+query, nil)
		r = mux.SetURLVars(r, map[string]string{"bucket": "b"})
		w := httptest.NewRecorder()
		s3a.ListObjectsV2Handler(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", query, w.Code, w.Body)
		}
		// The token type only marshals.
		var page struct {
			Contents              []ListEntry
			CommonPrefixes        []PrefixEntry
			NextContinuationToken string
			IsTruncated           bool
		}
		if err := xml.Unmarshal(w.Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		for _, c := range page.Contents {
			keys = append(keys, strings.TrimPrefix(c.Key, "a.zip/"))
		}
		for _, p := range page.CommonPrefixes {
			keys = append(keys, strings.TrimPrefix(p.Prefix, "a.zip/"))
		}
		result.NextContinuationToken, result.IsTruncated = page.NextContinuationToken, page.IsTruncated
		return keys, result
	}
	for query, want := range map[string]string{
		"prefix=a.zip/":                                   "1,d/1,d/2,d/s/3,e/1,z z",
		"prefix=a.zip/&delimiter=/":                       "1,z z,d/,e/",
		"prefix=a.zip/d/&delimiter=/":                     "d/1,d/2,d/s/",
		"prefix=a.zip/d/&start-after=a.zip/d/1":           "d/2,d/s/3",
		"prefix=a.zip/z&encoding-type=url":                "z%20z",
		"prefix=a.zip/none":                               "",
		"prefix=a.zip/&start-after=b":                     "",
		"prefix=a.zip/&max-keys=0":                        "",
		"prefix=a.zip/&delimiter=/&start-after=a.zip/d/":  "z z,e/",
		"prefix=a.zip/&delimiter=/&start-after=a.zip/d/1": "z z,e/",
	} {
		if keys, _ := list(query); strings.Join(keys, ",") != want {
			t.Errorf("%s: %q, want %q", query, strings.Join(keys, ","), want)
		}
	}
	for _, delimiter := range []string{"", "/"} {
		all, _ := list("prefix=a.zip/&delimiter=" + delimiter)
		var paged []string
		token := ""
		for {
			keys, page := list("prefix=a.zip/&max-keys=1&delimiter=" + delimiter + "&continuation-token=" + url.QueryEscape(token))
			paged = append(paged, keys...)
			if token = page.NextContinuationToken; !page.IsTruncated {
				break
			}
		}
		if len(paged) != len(all) {
			t.Errorf("delimiter %q: paged %v, want %v", delimiter, paged, all)
		}
	}
}

func TestArchiveCacheIsBounded(t *testing.T) {
	c := newArchiveCache(10 * 1024)
	for _, key := range []string{"a", "b", "c", "d"} {
		c.put(key, &openedArchive{content: make([]byte, 3*1024)})
	}
	if c.bytes > c.limit || c.lru.Len() != 2 || c.get("d") == nil || c.get("a") != nil {
		t.Fatalf("%d archives of %d bytes", c.lru.Len(), c.bytes)
	}
	c.put("huge", &openedArchive{content: make([]byte, 20*1024)})
	if c.bytes != 8*1024 || c.lru.Len() != 2 || c.get("c") == nil || c.get("d") == nil {
		t.Fatalf("%d archives of %d bytes after one over the limit", c.lru.Len(), c.bytes)
	}
}

func TestOpenArchiveStopsWaitingForCanceledRequest(t *testing.T) {
	s3a, filerImpl := newArchiveTestServer(t, map[string][]byte{"a.zip": makeZipArchive(t, map[string]string{"x": "y"})})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var entry *filer_pb.Entry
	filerImpl.mu.Lock()
	entry = filerImpl.entries["/buckets/b/a.zip"]
	filerImpl.mu.Unlock()
	if _, err := s3a.openArchive(ctx, "a.zip", entry); err != nil && err != context.Canceled {
		t.Fatal(err)
	}
	if a, err := s3a.openArchive(context.Background(), "a.zip", entry); err != nil || a.index.Find("x") == nil {
		t.Fatalf("after a canceled request: %v", err)
	}
}

// singleflight would end the process on a panic.
func TestOpenArchivePanicFailsTheRequestOnly(t *testing.T) {
	s3a, filerImpl := newArchiveTestServer(t, map[string][]byte{"a.zip": makeZipArchive(t, map[string]string{"x": "y"})})
	filerImpl.mu.Lock()
	entry := filerImpl.entries["/buckets/b/a.zip"]
	filerImpl.mu.Unlock()
	// One chunk, so that it is read by the goroutine that indexes.
	entry.Chunks = entry.Chunks[:1]
	entry.Chunks[0].Size = entry.Attributes.FileSize
	s3a.readerCache = nil
	if _, err := s3a.openArchive(context.Background(), "a.zip", entry); err == nil || !strings.Contains(err.Error(), "panic") {
		t.Fatalf("err = %v", err)
	}
}

func TestArchiveCacheKeyChunkVisibility(t *testing.T) {
	entry := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}, Chunks: []*filer_pb.FileChunk{
		{FileId: "3,0100000001", Size: 100, ModifiedTsNs: 1},
		{FileId: "3,0200000001", Size: 100, ModifiedTsNs: 2},
	}}
	before := archiveCacheKey(filer.ArchiveZip, entry)
	entry.Chunks[0].ModifiedTsNs = 3
	if archiveCacheKey(filer.ArchiveZip, entry) == before {
		t.Error("changing which chunk is visible reused the old archive index")
	}
}

func TestArchiveReadWithPartialInlineContent(t *testing.T) {
	s3a, f := newArchiveTestServer(t, map[string][]byte{"a.zip": makeZipArchive(t, map[string]string{"x": "chunked"})})
	f.mu.Lock()
	f.entries["/buckets/b/a.zip"].Content = []byte("partial")
	f.mu.Unlock()
	got := readArchiveKey(s3a, http.MethodGet, "a.zip/x", nil)
	if got.Code != http.StatusOK || got.Body.String() != "chunked" {
		t.Fatalf("GET = %d %q", got.Code, got.Body)
	}
}

func TestConcurrentArchiveRanges(t *testing.T) {
	s3a, _ := newArchiveTestServer(t, map[string][]byte{"a.zip": makeZipArchive(t, map[string]string{"x": "0123456789"})})
	for i := range 10 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			got := readArchiveKey(s3a, http.MethodGet, "a.zip/x", map[string]string{"Range": fmt.Sprintf("bytes=%d-%d", i, i)})
			if got.Code != http.StatusPartialContent || got.Body.String() != fmt.Sprint(i) {
				t.Fatalf("GET = %d %q", got.Code, got.Body)
			}
		})
	}
}

type unlistableArchiveFiler struct{ *ambiguousPutFiler }

func (unlistableArchiveFiler) ListEntries(*filer_pb.ListEntriesRequest, filer_pb.SeaweedFiler_ListEntriesServer) error {
	return status.Error(codes.Unavailable, "filer restarting")
}

// An empty listing would tell the client that the archive has no members.
func TestListInsideArchiveReportsFailedLookup(t *testing.T) {
	s3a, f := newArchiveTestServer(t, map[string][]byte{"a.zip": makeZipArchive(t, map[string]string{"x": "1"})})
	s3a.filerClient = newPutTestServer(t, startFakeFiler(t, unlistableArchiveFiler{f})).filerClient
	r := httptest.NewRequest(http.MethodGet, "/b?extract=zip", nil)
	got, err := s3a.listInsideArchive(r, listObjectsRequest{bucket: "b", prefix: "a.zip/", maxKeys: 10}, ListBucketResult{})
	if err == nil {
		t.Fatalf("no error, %d keys", len(got.Contents))
	}
}

// unscannableArchiveFiler answers the look for one child and fails longer listings.
type unscannableArchiveFiler struct{ *ambiguousPutFiler }

func (f unscannableArchiveFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if req.Limit == hiddenProbePageSize {
		return status.Error(codes.Unavailable, "filer restarting")
	}
	return f.ambiguousPutFiler.ListEntries(req, stream)
}

func TestListInsideArchiveReportsFailedScan(t *testing.T) {
	s3a, f := newArchiveTestServer(t, map[string][]byte{"a.zip": makeZipArchive(t, map[string]string{"x": "1"}), "a.zip/z": []byte("stored")})
	s3a.filerClient = newPutTestServer(t, startFakeFiler(t, unscannableArchiveFiler{f})).filerClient
	if found, err := s3a.probeChildren(t.Context(), "b", "a.zip"); err != nil || !found {
		t.Fatalf("probe = %v, %v", found, err)
	}
	r := httptest.NewRequest(http.MethodGet, "/b?extract=zip", nil)
	got, err := s3a.listInsideArchive(r, listObjectsRequest{bucket: "b", prefix: "a.zip/", maxKeys: 10}, ListBucketResult{})
	if err == nil {
		t.Fatalf("no error, %d keys", len(got.Contents))
	}
}

// signedArchiveServer has a caller whose own policies are the statements.
func signedArchiveServer(t *testing.T, statements string) (*S3ApiServer, *ambiguousPutFiler) {
	t.Helper()
	s3a, f := newArchiveTestServer(t, nil)
	s3a.bucketConfigCache.Set(identityTagBucket, &BucketConfig{Name: identityTagBucket})
	s3a.iam = newIdentityTagIAM(t, statements)
	s3a.iam.isAuthEnabled = true
	s3a.iam.objectEntryForPolicy = s3a.objectEntryForPolicy
	storeArchiveTestObject(f, "a.zip", makeZipArchive(t, map[string]string{"x": "1", "y.txt": "2"}))
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries["/buckets/"+identityTagBucket+"/a.zip"] = f.entries["/buckets/b/a.zip"]
	return s3a, f
}

func tagArchive(f *ambiguousPutFiler, status string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries["/buckets/"+identityTagBucket+"/a.zip"].Extended[s3_constants.AmzObjectTaggingPrefix+"status"] = []byte(status)
}

// A member has the tags of its archive, for whoever may read or not read it.
func TestArchiveMemberTagConditions(t *testing.T) {
	const bucket = "arn:aws:s3:::" + identityTagBucket
	for _, tc := range []struct {
		name, statements string
		status           map[string]int
	}{
		{"allow on tag", `{"Effect":"Allow","Action":"s3:GetObject","Resource":"` + bucket + `/*",
			"Condition":{"StringEquals":{"s3:ExistingObjectTag/status":"public"}}}`, map[string]int{"public": 200, "private": 403}},
		// The Deny names the archive, not what is in it.
		{"deny on tag of the archive", `{"Effect":"Allow","Action":"s3:GetObject","Resource":"` + bucket + `/*"},
			{"Effect":"Deny","Action":"s3:GetObject","Resource":"` + bucket + `/a.zip",
			"Condition":{"StringEquals":{"s3:ExistingObjectTag/status":"private"}}}`, map[string]int{"public": 200, "private": 404}},
	} {
		s3a, f := signedArchiveServer(t, tc.statements)
		for tag, want := range tc.status {
			tagArchive(f, tag)
			w := httptest.NewRecorder()
			s3a.iam.Auth(s3a.GetObjectHandler, s3_constants.ACTION_READ)(w, identityTagRequest(t, http.MethodGet, "a.zip/x?extract=zip"))
			if w.Code != want || (want == 200) != (w.Body.String() == "1") {
				t.Errorf("%s, %s: %d %q, want %d", tc.name, tag, w.Code, w.Body, want)
			}
		}
	}
}

func TestArchiveMemberBucketPolicyDenyOnArchiveTag(t *testing.T) {
	s3a, f := signedArchiveServer(t, `{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+identityTagBucket+`/*"}`)
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.iam.policyEngine = s3a.policyEngine
	if err := s3a.policyEngine.engine.SetBucketPolicy(identityTagBucket, `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+identityTagBucket+`/*"},
		{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+identityTagBucket+`/a.zip",
		 "Condition":{"StringEquals":{"s3:ExistingObjectTag/status":"private"}}}]}`); err != nil {
		t.Fatal(err)
	}
	for tag, want := range map[string]int{"public": 200, "private": 404} {
		tagArchive(f, tag)
		w := httptest.NewRecorder()
		s3a.iam.Auth(s3a.GetObjectHandler, s3_constants.ACTION_READ)(w, identityTagRequest(t, http.MethodGet, "a.zip/x?extract=zip"))
		if w.Code != want {
			t.Errorf("%s: %d %q, want %d", tag, w.Code, w.Body, want)
		}
	}
}

// An archive replaced between its lookup and its authorization is authorized as
// what is served.
func TestArchiveAuthorizedOnServedEntry(t *testing.T) {
	s3a, f := signedArchiveServer(t, `{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+identityTagBucket+`/*",
		"Condition":{"StringEquals":{"s3:ExistingObjectTag/status":"public"}}}`)
	r := identityTagRequest(t, http.MethodGet, "a.zip/x?extract=zip")
	r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), s3a.iam.lookupByIdentityName("reader")))
	for served, want := range map[string]bool{"private": false, "public": true} {
		tagArchive(f, served)
		entry, err := s3a.resolveObjectEntry(identityTagBucket, "a.zip", "")
		if err != nil {
			t.Fatal(err)
		}
		tagArchive(f, map[string]string{"private": "public", "public": "private"}[served])
		if code := s3a.authorizeArchiveRead(r, identityTagBucket, "a.zip", "", entry); (code == s3err.ErrNone) != want {
			t.Errorf("serving the %s archive: %v", served, code)
		}
	}
}

// Only a read may take the tags of the archive: a key to be written has none.
func TestArchiveTagsAreOnlyForReads(t *testing.T) {
	s3a, f := signedArchiveServer(t, `{"Effect":"Allow","Action":"s3:*","Resource":"*"}`)
	tagArchive(f, "public")
	for method, want := range map[string]int{http.MethodGet: 1, http.MethodHead: 1, http.MethodPut: 0, http.MethodDelete: 0} {
		extended, known := s3a.objectEntryForPolicy(identityTagRequest(t, method, "a.zip/x?extract=zip"), identityTagBucket, "a.zip/x")
		if _, tagged := extended[s3_constants.AmzObjectTaggingPrefix+"status"]; !known || tagged != (want == 1) {
			t.Errorf("%s: %v, %v", method, extended, known)
		}
	}
}

func TestStoredObjectComesBeforeArchive(t *testing.T) {
	s3a, f := newArchiveTestServer(t, map[string][]byte{
		"a.zip":         makeZipArchive(t, map[string]string{"x": "member", "dir": "member"}),
		"a.zip/x":       []byte("stored"),
		"a.zip/dir/sub": []byte("stored"),
	})
	f.mu.Lock()
	f.entries["/buckets/b/a.zip/dir"] = &filer_pb.Entry{Name: "dir", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	f.mu.Unlock()
	if got := readArchiveKey(s3a, http.MethodGet, "a.zip/dir", nil); got.Code != http.StatusOK || got.Body.String() != "member" {
		t.Errorf("member named like a directory: %d %q", got.Code, got.Body)
	}
	f.mu.Lock()
	f.lookupErr, f.lookupFailKey = status.Error(codes.Unavailable, "filer restarting"), "/buckets/b/a.zip"
	f.mu.Unlock()
	if got := readArchiveKey(s3a, http.MethodGet, "a.zip/x", nil); got.Code != http.StatusOK || got.Body.String() != "stored" {
		t.Errorf("with the archive out of reach: %d %q", got.Code, got.Body)
	}
}

// A key that ends in a slash names a stored directory marker, never a member.
func TestDirectoryMarkerComesBeforeArchive(t *testing.T) {
	s3a, f := newArchiveTestServer(t, map[string][]byte{"a.zip": makeZipArchive(t, map[string]string{"x": "member"})})
	tag := s3_constants.AmzObjectTaggingPrefix + "status"
	f.mu.Lock()
	f.entries["/buckets/b/a.zip"].Extended[tag] = []byte("archive")
	f.entries["/buckets/b/a.zip/dir"] = &filer_pb.Entry{
		Name: "dir", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: "application/x-directory"},
		Extended: map[string][]byte{tag: []byte("marker")},
	}
	f.mu.Unlock()
	r := httptest.NewRequest(http.MethodGet, "/b/a.zip/dir/?extract=zip", nil)
	if extended, known := s3a.objectEntryForPolicy(r, "b", "a.zip/dir/"); !known || string(extended[tag]) != "marker" {
		t.Errorf("policy decided on the tags of the %s", extended[tag])
	}
	f.mu.Lock()
	f.lookupErr, f.lookupFailKey = status.Error(codes.Unavailable, "filer restarting"), "/buckets/b/a.zip"
	f.mu.Unlock()
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		if got := readArchiveKey(s3a, method, "a.zip/dir/", nil); got.Code != http.StatusOK {
			t.Errorf("%s with the archive out of reach = %d", method, got.Code)
		}
	}
}

func TestUnsupportedArchiveMember(t *testing.T) {
	archive := makeZipArchive(t, map[string]string{"x": "encrypted"})
	archive[bytes.LastIndex(archive, []byte("PK\x01\x02"))+8] |= 1
	s3a, _ := newArchiveTestServer(t, map[string][]byte{"a.zip": archive})
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		if got := readArchiveKey(s3a, method, "a.zip/x", nil); got.Code != http.StatusNotImplemented {
			t.Errorf("%s = %d", method, got.Code)
		}
	}
}

func TestListInsideArchiveWithMetadata(t *testing.T) {
	s3a, f := signedArchiveServer(t, `{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::`+identityTagBucket+`/*",
		"Condition":{"StringEquals":{"s3:ExistingObjectTag/status":"public"}}}`)
	r := httptest.NewRequest(http.MethodGet, "/"+identityTagBucket+"?extract=zip", nil)
	r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=k")
	r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), s3a.iam.lookupByIdentityName("reader")))
	tagArchive(f, "public")
	req := listObjectsRequest{bucket: identityTagBucket, prefix: "a.zip/y", maxKeys: 10, userMetadata: s3a.listMetadataFor(r, identityTagBucket)}
	got, err := s3a.listInsideArchive(r, req, ListBucketResult{})
	if err != nil || len(got.Contents) != 1 || got.Contents[0].UserMetadata == nil {
		t.Fatalf("%+v, %v", got.Contents, err)
	}
	if items := got.Contents[0].UserMetadata.Items; len(items) != 1 || items[0].Key != "content-type" || !strings.HasPrefix(items[0].Value, "text/plain") {
		t.Errorf("metadata = %v", items)
	}
}

func TestListInsideArchiveBelowDeletedObject(t *testing.T) {
	s3a, f := newArchiveTestServer(t, map[string][]byte{"a.zip": makeZipArchive(t, map[string]string{"x": "1", "y": "1"})})
	f.mu.Lock()
	f.entries["/buckets/b"] = &filer_pb.Entry{Name: "b", IsDirectory: true}
	f.entries["/buckets/b/a.zip/x.versions"] = &filer_pb.Entry{Name: "x.versions", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
		s3_constants.ExtLatestVersionIdKey:          []byte("v1"),
		s3_constants.ExtLatestVersionFileNameKey:    []byte("v_v1"),
		s3_constants.ExtLatestVersionIsDeleteMarker: []byte("true"),
	}}
	f.mu.Unlock()
	keys := func() (keys []string) {
		t.Helper()
		listing, err := s3a.listInsideArchive(httptest.NewRequest(http.MethodGet, "/b?extract=zip", nil), listObjectsRequest{bucket: "b", prefix: "a.zip/", maxKeys: 10}, ListBucketResult{})
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range listing.Contents {
			keys = append(keys, c.Key)
		}
		return keys
	}
	if got := strings.Join(keys(), ","); got != "a.zip/x,a.zip/y" {
		t.Errorf("below a delete marker: %q", got)
	}
	storeArchiveTestObject(f, "a.zip/z", []byte("stored"))
	if got := keys(); len(got) != 0 {
		t.Errorf("below a stored object: %q", got)
	}
}
