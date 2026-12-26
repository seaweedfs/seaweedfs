package s3api

import (
	"context"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// minioStringMap decodes <UserMetadata> the way minio-go's StringMap does:
// one key per child element, named after it.
type minioStringMap map[string]string

func (m *minioStringMap) UnmarshalXML(d *xml.Decoder, _ xml.StartElement) error {
	*m = minioStringMap{}
	for {
		var e struct {
			XMLName xml.Name
			Value   string `xml:",chardata"`
		}
		err := d.Decode(&e)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		(*m)[e.XMLName.Local] = e.Value
	}
}

type listMetadataTestPage struct {
	XMLName  xml.Name `xml:"ListBucketResult"`
	Contents []struct {
		Key          string          `xml:"Key"`
		Size         int64           `xml:"Size"`
		UserMetadata *minioStringMap `xml:"UserMetadata"`
	} `xml:"Contents"`
}

func metadataTestTree() map[string][]*filer_pb.Entry {
	symlink := uint32(os.ModeSymlink | 0o777)
	dir := &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0o755)}
	return map[string][]*filer_pb.Entry{
		"/buckets/test": {
			{Name: "a", IsDirectory: true, Attributes: dir},
			{Name: "b", IsDirectory: true, Attributes: dir},
		},
		"/buckets/test/a": {
			// Uploaded with a type and user metadata; the internal and xattr
			// fields must not show, nor one no XML element can be named after.
			{Name: "doc.txt", Attributes: &filer_pb.FuseAttributes{FileSize: 5, Mime: "text/plain", FileMode: 0o644},
				Content: []byte("hello"),
				Extended: map[string][]byte{
					"X-Amz-Meta-Owner":          []byte("alice"),
					"x-amz-meta-legacy":         []byte("v1"),
					"X-Seaweedfs-Internal-Note": []byte("secret"),
					"xattr-user.comment":        []byte("hidden"),
					"X-Amz-Meta-A+b":            []byte("no element name"),
				}},
			// A symlink made through a mount: no data, no stored type.
			{Name: "models", Attributes: &filer_pb.FuseAttributes{FileMode: symlink, SymlinkTarget: "/data/models/base"}},
		},
		"/buckets/test/b": { // in name order, as the filer lists
			// No stored type: the name decides, as for HEAD.
			{Name: "conf.json", Attributes: &filer_pb.FuseAttributes{FileSize: 2, FileMode: 0o644}, Content: []byte("{}")},
			{Name: "link", Attributes: &filer_pb.FuseAttributes{FileMode: symlink, SymlinkTarget: "../数据/a b"}},
		},
	}
}

func metadataTestServer(t *testing.T, tree map[string][]*filer_pb.Entry) *S3ApiServer {
	t.Helper()
	filer := &recursiveFakeFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: tree}}
	s3a := newFailoverTestServer(t, startFakeFiler(t, filer))
	s3a.option.BucketsPath = "/buckets"
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("test", &BucketConfig{Name: "test"})
	return s3a
}

// listV2 runs ListObjectsV2Handler as identity; fromStore picks the recursive
// store read for a listing without a delimiter, otherwise the directory walk.
func listV2(t *testing.T, s3a *S3ApiServer, identity *Identity, fromStore bool, query url.Values) (string, listMetadataTestPage) {
	t.Helper()
	if !fromStore {
		s3a.recursiveListDeclined.Store("test", time.Now().Add(time.Hour))
		defer s3a.recursiveListDeclined.Delete("test")
	}
	query.Set("list-type", "2")
	r := httptest.NewRequest(http.MethodGet, "/test?"+query.Encode(), nil)
	r = mux.SetURLVars(r, map[string]string{"bucket": "test"})
	if identity != nil {
		r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), identity))
	}
	w := httptest.NewRecorder()
	s3a.ListObjectsV2Handler(w, r)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var page listMetadataTestPage
	require.NoError(t, xml.Unmarshal(w.Body.Bytes(), &page))
	return w.Body.String(), page
}

func metadataByKey(page listMetadataTestPage) map[string]minioStringMap {
	got := map[string]minioStringMap{}
	for _, c := range page.Contents {
		got[c.Key] = nil
		if c.UserMetadata != nil {
			got[c.Key] = *c.UserMetadata
		}
	}
	return got
}

func TestListObjectsV2MetadataLikeMinIO(t *testing.T) {
	s3a := metadataTestServer(t, metadataTestTree())
	for _, fromStore := range []bool{true, false} {
		body, page := listV2(t, s3a, nil, fromStore, url.Values{"metadata": {"true"}})
		assert.Equal(t, map[string]minioStringMap{
			"a/doc.txt":   {"content-type": "text/plain", "X-Amz-Meta-Owner": "alice", "X-Amz-Meta-Legacy": "v1"},
			"a/models":    {"content-type": "inode/symlink", "X-Amz-Meta-Seaweedfs-Symlink-Target": "/data/models/base"},
			"b/link":      {"content-type": "inode/symlink", "X-Amz-Meta-Seaweedfs-Symlink-Target": "../%E6%95%B0%E6%8D%AE/a%20b"},
			"b/conf.json": {"content-type": "application/json"},
		}, metadataByKey(page), "fromStore=%v", fromStore)
		assert.NotContains(t, body, "secret")
		assert.NotContains(t, body, "hidden")
		assert.NotContains(t, body, "no element name")
		assert.Contains(t, body, "<UserMetadata><content-type>inode/symlink</content-type>"+
			"<X-Amz-Meta-Seaweedfs-Symlink-Target>/data/models/base</X-Amz-Meta-Seaweedfs-Symlink-Target></UserMetadata>")
	}
}

// A listed object's metadata is what HEAD sends for it.
func TestListObjectsV2MetadataMatchesHead(t *testing.T) {
	s3a := metadataTestServer(t, metadataTestTree())
	tree := metadataTestTree()
	for _, dir := range []string{"/buckets/test/a", "/buckets/test/b"} {
		for _, entry := range tree[dir] {
			w := httptest.NewRecorder()
			s3a.setResponseHeaders(w, httptest.NewRequest(http.MethodHead, "/test/x", nil), entry, 0)
			head := map[string]string{"content-type": w.Header().Get("Content-Type")}
			for k, v := range w.Header() {
				if strings.HasPrefix(strings.ToLower(k), "x-amz-meta-") {
					head[http.CanonicalHeaderKey(k)] = v[0]
				}
			}
			delete(head, "X-Amz-Meta-A+b") // no XML element can be named so
			listed := map[string]string{}
			for _, item := range listUserMetadata(entry).Items {
				listed[item.Key] = item.Value
			}
			assert.Equal(t, head, listed, entry.Name)
		}
	}
}

func TestListObjectsV2WithoutMetadataIsUnchanged(t *testing.T) {
	s3a := metadataTestServer(t, metadataTestTree())
	for _, fromStore := range []bool{true, false} {
		plain, page := listV2(t, s3a, nil, fromStore, url.Values{})
		assert.NotContains(t, plain, "UserMetadata")
		assert.Len(t, page.Contents, 4)
		other, _ := listV2(t, s3a, nil, fromStore, url.Values{"metadata": {"false"}})
		assert.Equal(t, plain, other)
	}
}

// As in MinIO, a key's metadata lists only for a caller that may read the key,
// so a List grant alone shows no more than before.
func TestListObjectsV2MetadataNeedsReadOnTheKey(t *testing.T) {
	s3a := metadataTestServer(t, metadataTestTree())
	lister := &Identity{Name: "lister", Account: &AccountAdmin, Actions: []Action{"List:test"}}
	readerA := &Identity{Name: "reader-a", Account: &AccountAdmin, Actions: []Action{"List:test", "Read:test/a/*"}}
	admin := &Identity{Name: "admin", Account: &AccountAdmin, Actions: []Action{s3_constants.ACTION_ADMIN}}
	s3a.iam = &IdentityAccessManagement{identities: []*Identity{lister, readerA, admin}}
	s3a.iam.isAuthEnabled = true

	listedWith := func(identity *Identity, fromStore bool, query url.Values) map[string]bool {
		query.Set("metadata", "true")
		_, page := listV2(t, s3a, identity, fromStore, query)
		got := map[string]bool{}
		for _, c := range page.Contents {
			got[c.Key] = c.UserMetadata != nil
		}
		return got
	}
	for _, fromStore := range []bool{true, false} {
		assert.Equal(t, map[string]bool{"a/doc.txt": true, "a/models": true, "b/conf.json": true, "b/link": true}, listedWith(admin, fromStore, url.Values{}))
		assert.Equal(t, map[string]bool{"a/doc.txt": false, "a/models": false, "b/conf.json": false, "b/link": false}, listedWith(lister, fromStore, url.Values{}))
		assert.Equal(t, map[string]bool{"a/doc.txt": false, "a/models": false, "b/conf.json": false, "b/link": false}, listedWith(nil, fromStore, url.Values{}), "anonymous")
		assert.Equal(t, map[string]bool{"a/doc.txt": true, "a/models": true, "b/conf.json": false, "b/link": false}, listedWith(readerA, fromStore, url.Values{}))
	}
	// A delimiter page lists through the walk.
	assert.Equal(t, map[string]bool{"a/doc.txt": true, "a/models": true}, listedWith(readerA, true, url.Values{"prefix": {"a/"}, "delimiter": {"/"}}))
	assert.Equal(t, map[string]bool{"b/conf.json": false, "b/link": false}, listedWith(readerA, true, url.Values{"prefix": {"b/"}, "delimiter": {"/"}}))
}

// Under encoding-type=url the page escapes the key, but the read check gets it
// as stored.
func TestListObjectsV2MetadataEncodingTypeURL(t *testing.T) {
	s3a := metadataTestServer(t, map[string][]*filer_pb.Entry{
		"/buckets/test": {
			{Name: "空 link", Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeSymlink | 0o777), SymlinkTarget: "../t"}},
		},
	})
	reader := &Identity{Name: "r", Account: &AccountAdmin, Actions: []Action{"List:test", "Read:test/空*"}}
	s3a.iam = &IdentityAccessManagement{identities: []*Identity{reader}}
	s3a.iam.isAuthEnabled = true
	for _, fromStore := range []bool{true, false} {
		_, page := listV2(t, s3a, reader, fromStore, url.Values{"metadata": {"true"}, "encoding-type": {"url"}})
		require.Len(t, page.Contents, 1)
		assert.Equal(t, "%E7%A9%BA+link", page.Contents[0].Key)
		require.NotNil(t, page.Contents[0].UserMetadata)
		assert.Equal(t, "../t", (*page.Contents[0].UserMetadata)["X-Amz-Meta-Seaweedfs-Symlink-Target"])
	}
}

func TestListUserMetadataRoundTrips(t *testing.T) {
	in := ListUserMetadata{Items: []ListUserMetadataItem{{Key: "content-type", Value: "a<b"}, {Key: "X-Amz-Meta-K", Value: "v&w"}}}
	out, err := xml.Marshal(struct {
		XMLName xml.Name          `xml:"Contents"`
		M       *ListUserMetadata `xml:"UserMetadata"`
	}{M: &in})
	require.NoError(t, err)
	assert.Equal(t, "<Contents><UserMetadata><content-type>a&lt;b</content-type><X-Amz-Meta-K>v&amp;w</X-Amz-Meta-K></UserMetadata></Contents>", string(out))
	var back struct {
		M ListUserMetadata `xml:"UserMetadata"`
	}
	require.NoError(t, xml.Unmarshal(out, &back))
	assert.Equal(t, in, back.M)
}

// A bucket policy that denies GetObject on an object's tags hides that
// object's metadata from the listing, as it fails the GET.
func TestListObjectsV2MetadataHonorsExistingObjectTagDeny(t *testing.T) {
	tree := metadataTestTree()
	tree["/buckets/test/a"][0].Extended[s3_constants.AmzObjectTaggingPrefix+"classification"] = []byte("confidential")
	s3a := metadataTestServer(t, tree)
	reader := &Identity{Name: "reader", Account: &AccountAdmin, Actions: []Action{"List:test", "Read:test"}}
	s3a.iam = &IdentityAccessManagement{identities: []*Identity{reader}}
	s3a.iam.isAuthEnabled = true
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.iam.policyEngine = s3a.policyEngine
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("test", `{
		"Version": "2012-10-17",
		"Statement": [
			{"Effect": "Allow", "Principal": "*", "Action": ["s3:ListBucket", "s3:GetObject"],
			 "Resource": ["arn:aws:s3:::test", "arn:aws:s3:::test/*"]},
			{"Effect": "Deny", "Principal": "*", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::test/*",
			 "Condition": {"StringEquals": {"s3:ExistingObjectTag/classification": "confidential"}}}
		]
	}`))
	for _, fromStore := range []bool{true, false} {
		body, page := listV2(t, s3a, reader, fromStore, url.Values{"metadata": {"true"}})
		got := map[string]bool{}
		for _, c := range page.Contents {
			got[c.Key] = c.UserMetadata != nil
		}
		assert.Equal(t, map[string]bool{"a/doc.txt": false, "a/models": true, "b/conf.json": true, "b/link": true}, got, "fromStore=%v", fromStore)
		assert.NotContains(t, body, "alice", "fromStore=%v", fromStore)
	}
}

// An Allow on the tags is decided on the listed entry, even when a lookup of
// the key would find another version of it.
func TestListObjectsV2MetadataDecidesTagAllowOnTheListedEntry(t *testing.T) {
	tag := func(class string) map[string][]byte {
		return map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "class": []byte(class)}
	}
	tree := metadataTestTree()
	tree["/buckets/test/a"][0].Extended[s3_constants.AmzObjectTaggingPrefix+"class"] = []byte("secret")
	tree["/buckets/test/a"][1].Extended = tag("public")
	s3a := metadataTestServer(t, tree)
	lister := &Identity{Name: "lister", Account: &AccountAdmin, Actions: []Action{"List:test"}}
	s3a.iam = &IdentityAccessManagement{identities: []*Identity{lister}}
	s3a.iam.isAuthEnabled = true
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.iam.policyEngine = s3a.policyEngine
	lookups := 0
	s3a.iam.objectEntryForPolicy = func(*http.Request, string, string) (map[string][]byte, bool) {
		lookups++
		return tag("public"), true
	}
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("test", `{"Version": "2012-10-17", "Statement": [
		{"Effect": "Allow", "Principal": "*", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::test/*",
		 "Condition": {"StringEquals": {"s3:ExistingObjectTag/class": "public"}}}]}`))
	for _, fromStore := range []bool{true, false} {
		body, page := listV2(t, s3a, lister, fromStore, url.Values{"metadata": {"true"}})
		got := map[string]bool{}
		for _, c := range page.Contents {
			got[c.Key] = c.UserMetadata != nil
		}
		assert.Equal(t, map[string]bool{"a/doc.txt": false, "a/models": true, "b/conf.json": false, "b/link": false}, got, "fromStore=%v", fromStore)
		assert.NotContains(t, body, "alice", "fromStore=%v", fromStore)
	}
	assert.Zero(t, lookups)
}

// On a versioned bucket the pointer cached on a .versions folder keeps no
// type, user metadata or tags, so a metadata=true listing reads the current
// version's file, as GET and HEAD do: the version's own fields list, and the
// tag recheck sees the version's tags.
func TestListObjectsV2MetadataOfTheCurrentVersion(t *testing.T) {
	now := time.Now().Unix()
	versions := func(name, versionId string, size int) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name + s3_constants.VersionsFolder, IsDirectory: true,
			Attributes: &filer_pb.FuseAttributes{Mtime: now, FileMode: uint32(os.ModeDir | 0o755)},
			Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte(versionId),
				s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + versionId),
				s3_constants.ExtLatestVersionSizeKey:     []byte(strconv.Itoa(size)),
				s3_constants.ExtLatestVersionMtimeKey:    []byte(strconv.FormatInt(now, 10)),
				s3_constants.ExtLatestVersionETagKey:     []byte(`"5d41402abc4b2a76b9719d911017c592"`),
			}}
	}
	version := func(versionId, mime string, extended map[string]string) *filer_pb.Entry {
		e := &filer_pb.Entry{Name: "v_" + versionId, Content: []byte("hello"),
			Attributes: &filer_pb.FuseAttributes{FileSize: 5, Mtime: now, Mime: mime, FileMode: 0o644},
			Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)}}
		for k, v := range extended {
			e.Extended[k] = []byte(v)
		}
		return e
	}
	s3a := metadataTestServer(t, map[string][]*filer_pb.Entry{
		"/buckets/test": {versions("doc.txt", "v1", 5), versions("hid.txt", "v2", 5)},
		"/buckets/test/doc.txt" + s3_constants.VersionsFolder: {version("v1", "text/csv", map[string]string{"X-Amz-Meta-Owner": "bob"})},
		"/buckets/test/hid.txt" + s3_constants.VersionsFolder: {version("v2", "text/csv", map[string]string{
			"X-Amz-Meta-Owner": "carol", s3_constants.AmzObjectTaggingPrefix + "classification": "confidential"})},
	})
	s3a.bucketConfigCache.Set("test", &BucketConfig{Name: "test", Versioning: s3_constants.VersioningEnabled})
	reader := &Identity{Name: "reader", Account: &AccountAdmin, Actions: []Action{"List:test", "Read:test"}}
	s3a.iam = &IdentityAccessManagement{identities: []*Identity{reader}}
	s3a.iam.isAuthEnabled = true
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.iam.policyEngine = s3a.policyEngine
	require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("test", `{
		"Version": "2012-10-17",
		"Statement": [
			{"Effect": "Allow", "Principal": "*", "Action": ["s3:ListBucket", "s3:GetObject"],
			 "Resource": ["arn:aws:s3:::test", "arn:aws:s3:::test/*"]},
			{"Effect": "Deny", "Principal": "*", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::test/*",
			 "Condition": {"StringEquals": {"s3:ExistingObjectTag/classification": "confidential"}}}
		]
	}`))

	body, page := listV2(t, s3a, reader, true, url.Values{"metadata": {"true"}})
	assert.Equal(t, map[string]minioStringMap{"doc.txt": {"content-type": "text/csv", "X-Amz-Meta-Owner": "bob"}, "hid.txt": nil}, metadataByKey(page))
	assert.NotContains(t, body, "carol")
	plain, page := listV2(t, s3a, reader, true, url.Values{})
	assert.NotContains(t, plain, "UserMetadata")
	assert.Len(t, page.Contents, 2)
}

// A .versions pointer that names the current version's file without the cached
// size, mtime and ETag lists the object from that file, found in "<key>.versions".
func TestListVersionedObjectFromItsVersionFile(t *testing.T) {
	now := time.Now().Unix()
	s3a := metadataTestServer(t, map[string][]*filer_pb.Entry{
		"/buckets/test": {{Name: "doc.txt" + s3_constants.VersionsFolder, IsDirectory: true,
			Attributes: &filer_pb.FuseAttributes{Mtime: now, FileMode: uint32(os.ModeDir | 0o755)},
			Extended: map[string][]byte{
				s3_constants.ExtLatestVersionIdKey:       []byte("v1"),
				s3_constants.ExtLatestVersionFileNameKey: []byte("v_v1"),
			}}},
		"/buckets/test/doc.txt" + s3_constants.VersionsFolder: {{Name: "v_v1", Content: []byte("hello"),
			Attributes: &filer_pb.FuseAttributes{FileSize: 5, Mtime: now, FileMode: 0o644},
			Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v1")}}},
	})
	s3a.bucketConfigCache.Set("test", &BucketConfig{Name: "test", Versioning: s3_constants.VersioningEnabled})
	_, page := listV2(t, s3a, nil, true, url.Values{})
	require.Len(t, page.Contents, 1)
	assert.Equal(t, "doc.txt", page.Contents[0].Key)
	assert.Equal(t, int64(5), page.Contents[0].Size)
}

// lookupFailingFiler fails lookups in one directory (of one name, if set),
// as a filer that cannot be read for a moment.
type lookupFailingFiler struct {
	*recursiveFakeFiler
	failDir, failName string
}

func (f *lookupFailingFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if req.Directory == f.failDir && (f.failName == "" || req.Name == f.failName) {
		return nil, status.Error(codes.PermissionDenied, "injected lookup failure")
	}
	return f.recursiveFakeFiler.LookupDirectoryEntry(ctx, req)
}

// lookupMissingFiler answers one entry as missing to lookups while listings
// still return it, as when it is removed during a listing.
type lookupMissingFiler struct {
	*recursiveFakeFiler
	dir, name string
}

func (f *lookupMissingFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if req.Directory == f.dir && req.Name == f.name {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return f.recursiveFakeFiler.LookupDirectoryEntry(ctx, req)
}

// With metadata=true every versioned key reads its version file. A version
// file removed since the pointer was written skips the key, as a missing
// object would; any other failure fails the listing rather than answering a
// page that silently lacks the key.
func TestListObjectsV2MetadataVersionFileLookup(t *testing.T) {
	now := time.Now().Unix()
	tree := func() map[string][]*filer_pb.Entry {
		return map[string][]*filer_pb.Entry{
			"/buckets/test": {
				{Name: "a.txt", Content: []byte("a"), Attributes: &filer_pb.FuseAttributes{FileSize: 1, Mtime: now, FileMode: 0o644}},
				{Name: "doc.txt" + s3_constants.VersionsFolder, IsDirectory: true,
					Attributes: &filer_pb.FuseAttributes{Mtime: now, FileMode: uint32(os.ModeDir | 0o755)},
					Extended: map[string][]byte{
						s3_constants.ExtLatestVersionIdKey:       []byte("v1"),
						s3_constants.ExtLatestVersionFileNameKey: []byte("v_v1"),
						s3_constants.ExtLatestVersionSizeKey:     []byte("5"),
						s3_constants.ExtLatestVersionMtimeKey:    []byte(strconv.FormatInt(now, 10)),
						s3_constants.ExtLatestVersionETagKey:     []byte(`"5d41402abc4b2a76b9719d911017c592"`),
					}},
			},
		}
	}
	server := func(t *testing.T, filer filer_pb.SeaweedFilerServer) *S3ApiServer {
		s3a := newFailoverTestServer(t, startFakeFiler(t, filer))
		s3a.option.BucketsPath = "/buckets"
		s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
		s3a.bucketConfigCache.Set("test", &BucketConfig{Name: "test", Versioning: s3_constants.VersioningEnabled})
		return s3a
	}
	list := func(t *testing.T, s3a *S3ApiServer, query url.Values) (int, string) {
		query.Set("list-type", "2")
		r := httptest.NewRequest(http.MethodGet, "/test?"+query.Encode(), nil)
		r = mux.SetURLVars(r, map[string]string{"bucket": "test"})
		w := httptest.NewRecorder()
		s3a.ListObjectsV2Handler(w, r)
		return w.Code, w.Body.String()
	}

	t.Run("version file gone", func(t *testing.T) {
		s3a := server(t, &recursiveFakeFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: tree()}})
		code, body := list(t, s3a, url.Values{"metadata": {"true"}})
		require.Equal(t, http.StatusOK, code, body)
		assert.Contains(t, body, "<Key>a.txt</Key>")
		assert.NotContains(t, body, "<Key>doc.txt</Key>")
		// Without metadata the cached pointer still lists it.
		code, body = list(t, s3a, url.Values{})
		require.Equal(t, http.StatusOK, code, body)
		assert.Contains(t, body, "<Key>doc.txt</Key>")
	})
	t.Run("stale pointer lists the version that remains", func(t *testing.T) {
		// The null object lists before its .versions sibling, whose pointer names
		// a removed file; the remaining v1 is newer than the null object.
		stale := tree()
		stale["/buckets/test"] = []*filer_pb.Entry{
			{Name: "doc.txt", Content: []byte("old"),
				Attributes: &filer_pb.FuseAttributes{FileSize: 3, Mtime: now - 100, FileMode: 0o644},
				Extended:   map[string][]byte{"X-Amz-Meta-Owner": []byte("null-owner")}},
			stale["/buckets/test"][1],
			{Name: "z.txt", Content: []byte("z"), Attributes: &filer_pb.FuseAttributes{FileSize: 1, Mtime: now, FileMode: 0o644}},
		}
		stale["/buckets/test"][1].Extended[s3_constants.ExtLatestVersionIdKey] = []byte("v2")
		stale["/buckets/test"][1].Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_v2")
		stale["/buckets/test/doc.txt"+s3_constants.VersionsFolder] = []*filer_pb.Entry{{Name: "v_v1", Content: []byte("hello"),
			Attributes: &filer_pb.FuseAttributes{FileSize: 5, Mtime: now, FileMode: 0o644},
			Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v1"), "X-Amz-Meta-Owner": []byte("v1-owner")}}}
		s3a := server(t, &recursiveFakeFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: stale}})
		code, body := list(t, s3a, url.Values{"metadata": {"true"}})
		require.Equal(t, http.StatusOK, code, body)
		var page listMetadataTestPage
		require.NoError(t, xml.Unmarshal([]byte(body), &page))
		assert.Equal(t, map[string]minioStringMap{
			"doc.txt": {"content-type": "text/plain; charset=utf-8", "X-Amz-Meta-Owner": "v1-owner"},
			"z.txt":   {"content-type": "text/plain; charset=utf-8"},
		}, metadataByKey(page))
		assert.Len(t, page.Contents, 2)
	})
	t.Run("null object removed during the listing", func(t *testing.T) {
		// The walk saw the null object, but by the time the stale pointer is
		// rescanned it is gone too and no version remains: the key is retracted.
		gone := tree()
		gone["/buckets/test"] = []*filer_pb.Entry{
			{Name: "doc.txt", Content: []byte("old"), Attributes: &filer_pb.FuseAttributes{FileSize: 3, Mtime: now - 100, FileMode: 0o644}},
			gone["/buckets/test"][1],
			{Name: "z.txt", Content: []byte("z"), Attributes: &filer_pb.FuseAttributes{FileSize: 1, Mtime: now, FileMode: 0o644}},
		}
		s3a := server(t, &lookupMissingFiler{
			recursiveFakeFiler: &recursiveFakeFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: gone}},
			dir:                "/buckets/test", name: "doc.txt",
		})
		code, body := list(t, s3a, url.Values{"metadata": {"true"}})
		require.Equal(t, http.StatusOK, code, body)
		assert.NotContains(t, body, "<Key>doc.txt</Key>")
		assert.Contains(t, body, "<Key>z.txt</Key>")
	})
	t.Run("stale pointer beside a directory", func(t *testing.T) {
		// "doc.txt/" holds a child key and is newer than the remaining v1; it is
		// not a null object of "doc.txt", so v1 stays the key's current version.
		withDir := tree()
		withDir["/buckets/test"] = []*filer_pb.Entry{
			{Name: "doc.txt", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: now + 100, FileMode: uint32(os.ModeDir | 0o755)}},
			withDir["/buckets/test"][1],
		}
		withDir["/buckets/test"][1].Extended[s3_constants.ExtLatestVersionIdKey] = []byte("v2")
		withDir["/buckets/test"][1].Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_v2")
		withDir["/buckets/test/doc.txt"] = []*filer_pb.Entry{{Name: "child", Content: []byte("c"),
			Attributes: &filer_pb.FuseAttributes{FileSize: 1, Mtime: now, FileMode: 0o644}}}
		withDir["/buckets/test/doc.txt"+s3_constants.VersionsFolder] = []*filer_pb.Entry{{Name: "v_v1", Content: []byte("hello"),
			Attributes: &filer_pb.FuseAttributes{FileSize: 5, Mtime: now, FileMode: 0o644},
			Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v1"), "X-Amz-Meta-Owner": []byte("v1-owner")}}}
		s3a := server(t, &recursiveFakeFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: withDir}})
		code, body := list(t, s3a, url.Values{"metadata": {"true"}})
		require.Equal(t, http.StatusOK, code, body)
		var page listMetadataTestPage
		require.NoError(t, xml.Unmarshal([]byte(body), &page))
		assert.Equal(t, map[string]minioStringMap{
			"doc.txt":       {"content-type": "text/plain; charset=utf-8", "X-Amz-Meta-Owner": "v1-owner"},
			"doc.txt/child": {"content-type": "application/octet-stream"},
		}, metadataByKey(page))
	})
	t.Run("null object unreadable during the listing", func(t *testing.T) {
		// A failed read of the null object is not its absence: retracting the
		// key would page past an object that still exists.
		unreadable := tree()
		unreadable["/buckets/test"] = []*filer_pb.Entry{
			{Name: "doc.txt", Content: []byte("old"), Attributes: &filer_pb.FuseAttributes{FileSize: 3, Mtime: now - 100, FileMode: 0o644}},
			unreadable["/buckets/test"][1],
			{Name: "z.txt", Content: []byte("z"), Attributes: &filer_pb.FuseAttributes{FileSize: 1, Mtime: now, FileMode: 0o644}},
		}
		s3a := server(t, &lookupFailingFiler{
			recursiveFakeFiler: &recursiveFakeFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: unreadable}},
			failDir:            "/buckets/test", failName: "doc.txt",
		})
		code, body := list(t, s3a, url.Values{"metadata": {"true"}})
		assert.Equal(t, http.StatusInternalServerError, code, body)
	})
	t.Run("version file unreadable", func(t *testing.T) {
		withFile := tree()
		withFile["/buckets/test/doc.txt"+s3_constants.VersionsFolder] = []*filer_pb.Entry{{Name: "v_v1", Content: []byte("hello"),
			Attributes: &filer_pb.FuseAttributes{FileSize: 5, Mtime: now, FileMode: 0o644},
			Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("v1")}}}
		s3a := server(t, &lookupFailingFiler{
			recursiveFakeFiler: &recursiveFakeFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: withFile}},
			failDir:            "/buckets/test/doc.txt" + s3_constants.VersionsFolder,
		})
		code, body := list(t, s3a, url.Values{"metadata": {"true"}})
		assert.Equal(t, http.StatusInternalServerError, code, body)
		code, body = list(t, s3a, url.Values{})
		require.Equal(t, http.StatusOK, code, body)
		assert.Contains(t, body, "<Key>doc.txt</Key>")
	})
}
