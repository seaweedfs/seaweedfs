package s3api

import (
	"bytes"
	"context"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// The chunk bound is for PutObject and UploadPart, whose clients wait for the
// headers and retry SlowDown. The other writes through putToFiler keep their
// assigns under s3AssignVolumeTimeout alone, as before the bound existed. The
// filer sees which: an assign under the chunk bound arrives with at most
// s3ChunkTimeout left, one without it with nearly s3AssignVolumeTimeout.
func TestPutChunkTimeoutBoundsOnlyPutObjectAndUploadPart(t *testing.T) {
	util_http.InitGlobalHttpClient()
	objectPut := func(method, target, body string) *http.Request {
		r := httptest.NewRequest(method, target, strings.NewReader(body))
		return mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "o"})
	}
	for _, tc := range []struct {
		name    string
		bounded bool
		write   func(t *testing.T) *ambiguousPutFiler
	}{
		{"PutObject", true, func(t *testing.T) *ambiguousPutFiler {
			s3a, f := newMultipartInitiateSSETestServer(t, nil)
			rr := httptest.NewRecorder()
			s3a.PutObjectHandler(rr, objectPut(http.MethodPut, "http://s3/b/o", "object body"))
			if rr.Code != http.StatusOK {
				t.Fatalf("PutObject: %d %s", rr.Code, rr.Body.String())
			}
			return f
		}},
		{"UploadPart", true, func(t *testing.T) *ambiguousPutFiler {
			s3a, f := newMultipartInitiateSSETestServer(t, nil)
			rr := initiateMultipartWithHeaders(s3a, nil)
			if rr.Code != http.StatusOK {
				t.Fatalf("CreateMultipartUpload: %d %s", rr.Code, rr.Body.String())
			}
			var initiated InitiateMultipartUploadResult
			if err := xml.Unmarshal(rr.Body.Bytes(), &initiated); err != nil {
				t.Fatal(err)
			}
			rr = httptest.NewRecorder()
			s3a.PutObjectPartHandler(rr, objectPut(http.MethodPut, "http://s3/b/o?partNumber=1&uploadId="+*initiated.UploadId, "part body"))
			if rr.Code != http.StatusOK {
				t.Fatalf("UploadPart: %d %s", rr.Code, rr.Body.String())
			}
			return f
		}},
		{"mount POST", false, func(t *testing.T) *ambiguousPutFiler {
			s3a, f := newMultipartInitiateSSETestServer(t, nil)
			r := objectPut(http.MethodPost, "http://s3/b/dir/o", "object body")
			r = r.WithContext(context.WithValue(r.Context(), mountSSES3CollectionKey{}, "c"))
			// The assign is what counts here; the fake filer names no collection,
			// so the write is refused after it.
			s3a.PutObjectHandler(httptest.NewRecorder(), r)
			return f
		}},
		{"archive extraction", false, func(t *testing.T) *ambiguousPutFiler {
			s3a, f := newExtractTestServer(t)
			body := makeZipArchive(t, map[string]string{"a.txt": "hello"})
			r := httptest.NewRequest(http.MethodPut, "/b/dir/archive.zip", bytes.NewReader(body))
			r.Header.Set(s3_constants.AmzMetaSnowballAutoExtract, "true")
			rr := httptest.NewRecorder()
			s3a.extractZipObject(rr, r, "b", "dir/archive.zip", r.Body)
			if rr.Code != http.StatusOK || strings.Contains(rr.Body.String(), `"errors"`) {
				t.Fatalf("extraction: %d %s", rr.Code, rr.Body.String())
			}
			return f
		}},
		{"streamed UploadPartCopy", false, func(t *testing.T) *ambiguousPutFiler {
			f := &ambiguousPutFiler{volume: startFakeVolumeServer(t), apply: true, entries: map[string]*filer_pb.Entry{}}
			s3a := newPutTestServer(t, startFakeFiler(t, f))
			content := []byte("inline-content")
			src := &filer_pb.Entry{Name: "src", Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(content))}, Content: content}
			r := httptest.NewRequest(http.MethodPut, "/b/dst?partNumber=1&uploadId=u1", nil)
			if _, _, code := s3a.copyObjectPartViaReencryption(r, src, 0, int64(len(content))-1, "b", "dst", "u1", 1, &filer_pb.Entry{}); code != s3err.ErrNone {
				t.Fatalf("UploadPartCopy: %v", code)
			}
			return f
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := tc.write(t)
			f.mu.Lock()
			budgets := append([]time.Duration(nil), f.assignBudgets...)
			f.mu.Unlock()
			if len(budgets) == 0 {
				t.Fatal("no assign reached the filer with a deadline")
			}
			for _, left := range budgets {
				if bounded := left <= s3ChunkTimeout; bounded != tc.bounded {
					t.Errorf("assign arrived with %v left: under the chunk bound = %v, want %v", left, bounded, tc.bounded)
				}
			}
		})
	}
}
