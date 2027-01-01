package s3api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// A bucket's tag set holds up to 50 tags, unlike an object's 10, and no key
// twice.
func TestPutBucketTaggingTagCountLimit(t *testing.T) {
	const bucket = "tag-limit-bucket"
	for _, tc := range []struct {
		tags      int
		repeatKey bool // the last tag repeats the first tag's key
		emptyKey  bool // the first tag has an empty key
		wantCode  int
	}{
		{tags: 10, wantCode: http.StatusOK},
		{tags: 11, wantCode: http.StatusOK},
		{tags: 50, wantCode: http.StatusOK},
		{tags: 51, wantCode: http.StatusBadRequest},
		{tags: 2, repeatKey: true, wantCode: http.StatusBadRequest},
		{tags: 51, repeatKey: true, wantCode: http.StatusBadRequest},
		{tags: 1, emptyKey: true, wantCode: http.StatusBadRequest},
	} {
		name := fmt.Sprintf("%d tags", tc.tags)
		if tc.repeatKey {
			name += " with a repeated key"
		}
		if tc.emptyKey {
			name += " with an empty key"
		}
		t.Run(name, func(t *testing.T) {
			filer := &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{"/buckets/" + bucket: {Name: bucket, IsDirectory: true}}}
			s3a := newPutTestServer(t, startFakeFiler(t, filer))
			s3a.iam = &IdentityAccessManagement{isAuthEnabled: true}
			s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket})

			var body strings.Builder
			body.WriteString("<Tagging><TagSet>")
			for i := 0; i < tc.tags; i++ {
				key := fmt.Sprintf("key%d", i)
				if tc.repeatKey && i == tc.tags-1 {
					key = "key0"
				}
				if tc.emptyKey && i == 0 {
					key = ""
				}
				fmt.Fprintf(&body, "<Tag><Key>%s</Key><Value>value%d</Value></Tag>", key, i)
			}
			body.WriteString("</TagSet></Tagging>")

			req := httptest.NewRequest(http.MethodPut, "/"+bucket+"?tagging", strings.NewReader(body.String()))
			req = mux.SetURLVars(req, map[string]string{"bucket": bucket})
			rr := httptest.NewRecorder()
			s3a.PutBucketTaggingHandler(rr, req)

			if rr.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d; body: %s", rr.Code, tc.wantCode, rr.Body.String())
			}
			if tc.wantCode != http.StatusOK {
				if !strings.Contains(rr.Body.String(), "<Code>InvalidTag</Code>") {
					t.Fatalf("body = %s, want InvalidTag", rr.Body.String())
				}
				if len(filer.entries["/buckets/"+bucket].Content) > 0 {
					t.Fatalf("rejected tag set was written to the filer")
				}
				return
			}
			var stored s3_pb.BucketMetadata
			if err := proto.Unmarshal(filer.entries["/buckets/"+bucket].Content, &stored); err != nil {
				t.Fatalf("decode stored bucket metadata: %v", err)
			}
			if len(stored.Tags) != tc.tags {
				t.Fatalf("stored %d tags, want %d", len(stored.Tags), tc.tags)
			}
		})
	}
}

// The tags, the CORS and the encryption configuration are stored together. Terraform sets
// and removes them at the same time, and each request has to leave those of the others.
func TestBucketSettingsChangedAtTheSameTime(t *testing.T) {
	setSSES3SuperKeyForTest(t, make([]byte, 32)) // for PutBucketEncryption
	type change struct {
		name     string
		handler  func(*S3ApiServer) http.HandlerFunc
		method   string
		resource string
		body     string
	}
	set := []change{
		{"tags", func(s *S3ApiServer) http.HandlerFunc { return s.PutBucketTaggingHandler }, http.MethodPut, "tagging",
			`<Tagging><TagSet><Tag><Key>team</Key><Value>a</Value></Tag></TagSet></Tagging>`},
		{"CORS", func(s *S3ApiServer) http.HandlerFunc { return s.PutBucketCorsHandler }, http.MethodPut, "cors",
			`<CORSConfiguration><CORSRule><AllowedMethod>GET</AllowedMethod><AllowedOrigin>*</AllowedOrigin></CORSRule></CORSConfiguration>`},
		{"encryption", func(s *S3ApiServer) http.HandlerFunc { return s.PutBucketEncryptionHandler }, http.MethodPut, "encryption",
			`<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>`},
	}
	remove := []change{
		{"tags", func(s *S3ApiServer) http.HandlerFunc { return s.DeleteBucketTaggingHandler }, http.MethodDelete, "tagging", ""},
		{"CORS", func(s *S3ApiServer) http.HandlerFunc { return s.DeleteBucketCorsHandler }, http.MethodDelete, "cors", ""},
		{"encryption", func(s *S3ApiServer) http.HandlerFunc { return s.DeleteBucketEncryptionHandler }, http.MethodDelete, "encryption", ""},
	}
	for i := range set {
		for j := range set {
			if i == j {
				continue
			}
			t.Run(set[i].name+" during "+set[j].name, func(t *testing.T) {
				filer := &changingFiler{stampingFiler: newStampingFiler(t)}
				s3a := newPutTestServer(t, startFakeFiler(t, filer))
				s3a.iam = &IdentityAccessManagement{}
				apply := func(c change) {
					rr := httptest.NewRecorder()
					c.handler(s3a)(rr, newBucketRequest(c.method, "b", c.resource, c.body))
					assert.Less(t, rr.Code, 300, "%s %s: %s", c.method, c.name, rr.Body)
				}
				stored := func() (names []string) {
					metadata, err := bucketMetadataOf("b", filer.entries["/buckets/b"])
					require.NoError(t, err)
					if len(metadata.Tags) > 0 {
						names = append(names, "tags")
					}
					if metadata.CORS != nil {
						names = append(names, "CORS")
					}
					if metadata.Encryption != nil {
						names = append(names, "encryption")
					}
					return names
				}
				filer.change = func() { apply(set[i]) }
				apply(set[j])
				require.ElementsMatch(t, []string{set[i].name, set[j].name}, stored())
				filer.change = func() { apply(remove[i]) }
				apply(remove[j])
				require.Empty(t, stored())
			})
		}
	}

	t.Run("after ten other changes", func(t *testing.T) {
		filer := &changingFiler{stampingFiler: newStampingFiler(t)}
		s3a := newPutTestServer(t, startFakeFiler(t, filer))
		s3a.iam = &IdentityAccessManagement{}
		others := 0
		var other func()
		other = func() {
			if others++; others < 10 {
				filer.change = other
			}
			filer.entries["/buckets/b"].Extended = map[string][]byte{s3_constants.ExtVersioningKey: []byte(strconv.Itoa(others))}
		}
		filer.change = other
		rr := httptest.NewRecorder()
		s3a.PutBucketTaggingHandler(rr, newBucketRequest(http.MethodPut, "b", "tagging", set[0].body))
		require.Equal(t, http.StatusOK, rr.Code, "%s", rr.Body)
		metadata, err := bucketMetadataOf("b", filer.entries["/buckets/b"])
		require.NoError(t, err)
		require.Equal(t, map[string]string{"team": "a"}, metadata.Tags)
		require.Equal(t, "10", string(filer.entries["/buckets/b"].Extended[s3_constants.ExtVersioningKey]), "the other changes are kept")
	})

	t.Run("an internal directory", func(t *testing.T) {
		filer := newStampingFiler(t)
		filer.entries["/buckets/.system"] = &filer_pb.Entry{Name: ".system", IsDirectory: true}
		s3a := newPutTestServer(t, startFakeFiler(t, filer))
		s3a.iam = &IdentityAccessManagement{}
		for _, c := range set {
			rr := httptest.NewRecorder()
			c.handler(s3a)(rr, newBucketRequest(c.method, ".system", c.resource, c.body))
			require.Equal(t, http.StatusNotFound, rr.Code, "%s: %s", c.name, rr.Body)
			require.Empty(t, filer.entries["/buckets/.system"].Content, c.name)
		}
	})

	t.Run("a bucket that is gone", func(t *testing.T) {
		filer := &changingFiler{stampingFiler: newStampingFiler(t)}
		s3a := newPutTestServer(t, startFakeFiler(t, filer))
		s3a.iam = &IdentityAccessManagement{}
		filer.change = func() { delete(filer.entries, "/buckets/b") }
		rr := httptest.NewRecorder()
		s3a.PutBucketTaggingHandler(rr, newBucketRequest(http.MethodPut, "b", "tagging", set[0].body))
		require.Equal(t, http.StatusNotFound, rr.Code, "%s", rr.Body)
		require.Contains(t, rr.Body.String(), "NoSuchBucket")
	})
}
