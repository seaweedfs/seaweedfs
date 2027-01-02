package s3api

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// An object made of one empty part, uploaded or copied, is read like any other.
func TestObjectOfOneEmptyPart(t *testing.T) {
	t.Cleanup(SetupTestKMS(t).Cleanup)
	key := customerKeyHeaders(0x41)
	for name, tt := range map[string]struct{ initiate, part map[string]string }{
		"none":    {},
		"SSE-C":   {key, key},
		"SSE-S3":  {initiate: map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256}},
		"SSE-KMS": {initiate: map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmKMS}},
	} {
		for _, copied := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s copied=%v", name, copied), func(t *testing.T) {
				s3a, f := newMultipartInitiateSSETestServer(t, nil)
				f.entries["/buckets/b/src"] = &filer_pb.Entry{Name: "src", Attributes: &filer_pb.FuseAttributes{}}
				rr := initiateMultipartWithHeaders(s3a, tt.initiate)
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
				var initiated InitiateMultipartUploadResult
				require.NoError(t, xml.Unmarshal(rr.Body.Bytes(), &initiated))

				send := func(handler http.HandlerFunc, method, query, body string, headers ...map[string]string) *httptest.ResponseRecorder {
					req := httptest.NewRequest(method, "http://s3/b/o?"+query, strings.NewReader(body))
					req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "o"})
					for _, values := range headers {
						for name, value := range values {
							req.Header.Set(name, value)
						}
					}
					w := httptest.NewRecorder()
					handler(w, req)
					return w
				}
				partQuery := "partNumber=1&uploadId=" + *initiated.UploadId
				if copied {
					rr = send(s3a.CopyObjectPartHandler, http.MethodPut, partQuery, "", tt.part, map[string]string{"X-Amz-Copy-Source": "/b/src"})
				} else {
					rr = send(s3a.PutObjectPartHandler, http.MethodPut, partQuery, "", tt.part)
				}
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

				rr = send(s3a.CompleteMultipartUploadHandler, http.MethodPost, "uploadId="+*initiated.UploadId,
					"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>"+rr.Header()["ETag"][0]+"</ETag></Part></CompleteMultipartUpload>")
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
				require.NotContains(t, rr.Body.String(), "<Error>")

				if name == "SSE-C" {
					require.Equal(t, http.StatusBadRequest, send(s3a.GetObjectHandler, http.MethodGet, "", "").Code)
				}
				rr = send(s3a.GetObjectHandler, http.MethodGet, "", "", tt.part)
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
				require.Empty(t, rr.Body.String())
				for method, handler := range map[string]http.HandlerFunc{http.MethodGet: s3a.GetObjectHandler, http.MethodHead: s3a.HeadObjectHandler} {
					rr = send(handler, method, "partNumber=1", "", tt.part)
					require.Equal(t, http.StatusOK, rr.Code, "%s of part 1: %s", method, rr.Body.String())
					require.Equal(t, "0", rr.Header().Get("Content-Length"))
				}
			})
		}
	}
}
