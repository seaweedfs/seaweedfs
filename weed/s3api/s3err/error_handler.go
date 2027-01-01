package s3err

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go/private/protocol/xml/xmlutil"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util/request_id"
)

type mimeType string

const (
	mimeNone mimeType = ""
	MimeXML  mimeType = "application/xml"

	errorResponseBodyDrainTimeout = 30 * time.Second

	// BucketRegionHeader carries the region a client must sign for; SDKs read
	// it to re-sign a request they sent with the wrong one.
	BucketRegionHeader = "x-amz-bucket-region"
)

var region atomic.Pointer[string]

// SetRegion sets the region this gateway serves, named in wrong-region errors.
func SetRegion(r string) { region.Store(&r) }

// Region is the region this gateway serves, empty when none is configured.
func Region() string {
	if r := region.Load(); r != nil {
		return *r
	}
	return ""
}

// BucketRegion is the region that clients are told for a bucket. Without a
// configured one any is accepted, and it is that of GetBucketLocation, whose
// empty answer means us-east-1.
func BucketRegion() string {
	if r := Region(); r != "" {
		return r
	}
	return "us-east-1"
}

// isHeadBucket reports whether r is a HeadBucket. S3 answers it with the region
// even if the caller has no access to the bucket, and the SDKs look for a region
// with a request that is not signed.
func isHeadBucket(r *http.Request) bool {
	vars := mux.Vars(r)
	return r.Method == http.MethodHead && vars["bucket"] != "" && vars["object"] == ""
}

func isWrongRegion(errorCode ErrorCode) bool {
	return errorCode == ErrAuthorizationHeaderWrongRegion || errorCode == ErrAuthorizationQueryWrongRegion
}

func WriteAwsXMLResponse(w http.ResponseWriter, r *http.Request, statusCode int, result interface{}) {
	var bytesBuffer bytes.Buffer
	err := xmlutil.BuildXML(result, xml.NewEncoder(&bytesBuffer))
	if err != nil {
		WriteErrorResponse(w, r, ErrInternalError)
		return
	}
	WriteResponse(w, r, statusCode, bytesBuffer.Bytes(), MimeXML)
}

func WriteXMLResponse(w http.ResponseWriter, r *http.Request, statusCode int, response interface{}) {
	WriteResponse(w, r, statusCode, EncodeXMLResponse(response), MimeXML)
}

func WriteEmptyResponse(w http.ResponseWriter, r *http.Request, statusCode int) {
	WriteResponse(w, r, statusCode, []byte{}, mimeNone)
	PostLog(r, statusCode, ErrNone)
}

func WriteErrorResponse(w http.ResponseWriter, r *http.Request, errorCode ErrorCode) {
	WriteErrorResponseWithMessage(w, r, errorCode, "")
}

// WriteErrorResponseWithMessage writes an S3 error response that uses the
// standard error code mapping (status + Code). When message is non-empty,
// it overrides the default Message field so the caller can surface why the
// request was rejected (e.g. which POST policy condition failed) instead
// of the generic APIError Description.
func WriteErrorResponseWithMessage(w http.ResponseWriter, r *http.Request, errorCode ErrorCode, message string) {
	r, _ = request_id.Ensure(r)
	apiError := GetAPIError(errorCode)
	errorResponse := ErrorResponseFor(r, errorCode)
	if message != "" {
		errorResponse.Message = message
	}
	drainRequestBody(w, r)
	if apiError.Code == "SlowDown" {
		// Tell the client how long to back off, so an SDK that honours it
		// waits instead of retrying straight into the overload.
		w.Header().Set("Retry-After", "1")
	}
	if isWrongRegion(errorCode) || isHeadBucket(r) && errorCode != ErrNoSuchBucket {
		w.Header().Set(BucketRegionHeader, BucketRegion())
	}
	WriteXMLResponse(w, r, apiError.HTTPStatusCode, errorResponse)
	PostLog(r, apiError.HTTPStatusCode, errorCode)
}

// ErrorResponseFor builds the <Error> document WriteErrorResponse sends for
// errorCode, for a caller that has to write it into a response already begun.
func ErrorResponseFor(r *http.Request, errorCode ErrorCode) RESTErrorResponse {
	r, reqID := request_id.Ensure(r)
	vars := mux.Vars(r)
	bucket := vars["bucket"]
	object := vars["object"]
	if strings.HasPrefix(object, "/") {
		object = object[1:]
	}
	resp := getRESTErrorResponse(GetAPIError(errorCode), r.URL.Path, bucket, object, reqID)
	if isWrongRegion(errorCode) {
		resp.Region = Region()
		resp.Message += fmt.Sprintf("; expecting '%s'", resp.Region)
	}
	return resp
}

// StartStreamingResponse sends the status line and the headers every response
// carries, without a Content-Length, for a body the caller writes in pieces.
func StartStreamingResponse(w http.ResponseWriter, r *http.Request, statusCode int, mType mimeType) {
	setCommonHeaders(w, r)
	if mType != mimeNone {
		w.Header().Set("Content-Type", string(mType))
	}
	w.WriteHeader(statusCode)
}

func drainRequestBody(w http.ResponseWriter, r *http.Request) {
	if r == nil || r.Body == nil || r.Body == http.NoBody {
		return
	}
	rc := http.NewResponseController(w)
	if err := rc.SetReadDeadline(time.Now().Add(errorResponseBodyDrainTimeout)); err == nil {
		defer rc.SetReadDeadline(time.Time{})
	}
	body := io.Reader(r.Body)
	// A signed body is checked before any of it is handed out, and one over the
	// handlers' limit is not read at all. The client still has to send it.
	if signed, ok := body.(interface{ Unverified() io.Reader }); ok {
		body = signed.Unverified()
	}
	_, _ = io.Copy(io.Discard, body)
}

// maxErrorText is enough for the longest path to an object: a bucket name of
// 63 bytes and a key of 1024.
const maxErrorText = 1100

// ErrorText returns text for an error response, which anyone can get, cut if it
// is longer than the name of an object can be.
func ErrorText(text string) string {
	if len(text) <= maxErrorText {
		return text
	}
	cut := maxErrorText
	for cut > maxErrorText-utf8.UTFMax && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut] + "..."
}

func getRESTErrorResponse(err APIError, resource string, bucket, object, requestID string) RESTErrorResponse {
	return RESTErrorResponse{
		Code:       err.Code,
		BucketName: ErrorText(bucket),
		Key:        ErrorText(object),
		Message:    err.Description,
		Resource:   ErrorText(resource),
		RequestID:  requestID,
	}
}

// Encodes the response headers into XML format.
func EncodeXMLResponse(response interface{}) []byte {
	return encodeXML(xml.Header, response)
}

// EncodeXMLBody encodes response without the XML declaration, for a body
// whose declaration was already sent.
func EncodeXMLBody(response interface{}) []byte {
	return encodeXML("", response)
}

func encodeXML(declaration string, response interface{}) []byte {
	var body bytes.Buffer
	body.WriteString(declaration)
	xml.NewEncoder(&body).Encode(response)
	return body.Bytes()
}

func setCommonHeaders(w http.ResponseWriter, r *http.Request) {
	_, reqID := request_id.Ensure(r)
	w.Header().Set(request_id.AmzRequestIDHeader, reqID)
	w.Header().Set("Accept-Ranges", "bytes")

	// Handle CORS headers for requests with Origin header
	if r.Header.Get("Origin") != "" {
		// Use mux.Vars to detect bucket-specific requests more reliably
		vars := mux.Vars(r)
		bucket := vars["bucket"]
		isBucketRequest := bucket != ""

		if !isBucketRequest {
			// Service-level request (like OPTIONS /) - apply static CORS if none set
			if w.Header().Get("Access-Control-Allow-Origin") == "" {
				w.Header().Set("Access-Control-Allow-Origin", "*")
				w.Header().Set("Access-Control-Allow-Methods", "*")
				w.Header().Set("Access-Control-Allow-Headers", "*")
				w.Header().Set("Access-Control-Expose-Headers", "*")
				w.Header().Set("Access-Control-Allow-Credentials", "true")
			}
		} else {
			// Bucket-specific request - preserve existing CORS headers or set default
			// This handles cases where CORS middleware set headers but auth failed
			if w.Header().Get("Access-Control-Allow-Origin") == "" {
				// No CORS headers were set by middleware, so this request doesn't match any CORS rule
				// According to CORS spec, we should not set CORS headers for non-matching requests
				// However, if the bucket has CORS config but request doesn't match,
				// we still should not set headers here as it would be incorrect
			}
			// If CORS headers were already set by middleware, preserve them
		}
	}
}

// bodyAllowedForStatus is a copy of http.bodyAllowedForStatus non-exported function.
func bodyAllowedForStatus(status int) bool {
	switch {
	case status >= 100 && status <= 199:
		return false
	case status == http.StatusNoContent:
		return false
	case status == http.StatusNotModified:
		return false
	}
	return true
}

func WriteResponse(w http.ResponseWriter, r *http.Request, statusCode int, response []byte, mType mimeType) {
	setCommonHeaders(w, r)
	canHaveBody := bodyAllowedForStatus(statusCode)
	if response != nil && canHaveBody {
		w.Header().Set("Content-Length", strconv.Itoa(len(response)))
	}
	if mType != mimeNone {
		w.Header().Set("Content-Type", string(mType))
	}
	w.WriteHeader(statusCode)
	if response != nil && canHaveBody && r.Method != http.MethodHead {
		glog.V(4).Infof("status %d %s: %s", statusCode, mType, response)
		_, err := w.Write(response)
		if err != nil {
			glog.V(1).Infof("write err: %v", err)
		}
		w.(http.Flusher).Flush()
	}
}

// If none of the http routes match respond with MethodNotAllowed
func NotFoundHandler(w http.ResponseWriter, r *http.Request) {
	glog.V(2).Infof("unsupported %s %s", r.Method, r.RequestURI)
	WriteErrorResponse(w, r, ErrMethodNotAllowed)
}
