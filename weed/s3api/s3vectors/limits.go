package s3vectors

import (
	"bytes"
	"context"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"golang.org/x/sync/semaphore"
)

func (s *Server) SetLimiter(limit func(http.HandlerFunc, string) http.HandlerFunc) {
	s.limit = limit
}

// SetBucketLimiter sets what charges a bucket's own request limits once the
// caller is authorized on it; the limiter set by SetLimiter then charges only
// the global limits for a request that names a bucket.
func (s *Server) SetBucketLimiter(limit func(r *http.Request, bucket, action string) (release func(), errCode s3err.ErrorCode)) {
	s.limitBucket = limit
}

func (s *Server) SetRequestLimits(maxRequests, maxBytes int64) {
	if maxRequests <= 0 {
		maxRequests = 16
	}
	if maxBytes <= 0 {
		maxBytes = 8 * maxRequestBodyBytes
	}
	s.requestSlots = semaphore.NewWeighted(maxRequests)
	s.bodies = util.NewBodyBudget(maxBytes, maxRequestBodyBytes)
}

func (s *Server) limitRequest(handler http.HandlerFunc, w http.ResponseWriter, r *http.Request) {

	op := operationFromRequest(r)
	var target interface{} = &struct{}{}
	resolve := func() (vectorBucketARNs, error) { return vectorBucketARNs{}, nil }
	switch op {
	case "TagResource", "UntagResource", "ListTagsForResource":
		req := &struct {
			ResourceArn string `json:"resourceArn"`
		}{}
		target = req
		resolve = func() (vectorBucketARNs, error) { arns, _, err := s.tagTarget(r, req.ResourceArn); return arns, err }
	case "CreateVectorBucket":
		req := &struct {
			VectorBucketName string `json:"vectorBucketName"`
		}{}
		target = req
		resolve = func() (vectorBucketARNs, error) { return vectorBucketARNs{bucket: req.VectorBucketName}, nil }
	case "GetVectorBucket", "DeleteVectorBucket", "PutVectorBucketPolicy", "GetVectorBucketPolicy", "DeleteVectorBucketPolicy", "PutVectorBucketDefaultIndexMode", "ListIndexes":
		req := &GetVectorBucketRequest{}
		target = req
		resolve = func() (vectorBucketARNs, error) { return s.bucketARNs(req.VectorBucketName, req.VectorBucketArn) }
	case "CreateIndex", "GetIndex", "DeleteIndex", "UpdateIndexMode", "PutVectors", "GetVectors", "DeleteVectors", "ListVectors", "QueryVectors", "UpdateMetadataConfiguration":
		req := &GetIndexRequest{}
		target = req
		resolve = func() (vectorBucketARNs, error) {
			return s.resolveIndexARNs(req.VectorBucketName, req.VectorBucketArn, req.IndexName, req.IndexArn)
		}
	}
	if r.Method == http.MethodPost {
		if err := readJSON(r, target); err != nil {
			writeError(w, http.StatusBadRequest, "ValidationException", err.Error())
			return
		}
	}
	if info, ok := r.Context().Value(requestInfoKey{}).(*requestInfo); ok && r.Method == http.MethodPost {
		r = r.Clone(r.Context())
		r.ContentLength = int64(len(info.body))
		r.Body = io.NopCloser(bytes.NewReader(info.body))
	}
	arns, err := resolve()
	if err != nil {
		writeError(w, http.StatusBadRequest, "ValidationException", err.Error())
		return
	}

	setRequestTarget(r, arns.bucket, arns.index)
	vars := make(map[string]string, len(mux.Vars(r))+2)
	for k, v := range mux.Vars(r) {
		vars[k] = v
	}
	vars["bucket"], vars["object"] = arns.bucket, arns.index
	r = mux.SetURLVars(r, vars)
	action := s3_constants.ACTION_WRITE
	if strings.HasPrefix(op, "Get") || strings.HasPrefix(op, "List") || op == "QueryVectors" {
		action = s3_constants.ACTION_READ
	}
	limited := r
	if arns.bucket != "" && s.limitBucket != nil {
		// The bucket comes from the request body, so the limiter here charges
		// only the global limits (and the upload slot). The bucket's own
		// limits are charged once the handler has authorized the caller on
		// it (limitAuthorized), as the S3 routes run iam.Auth before cb.Limit.
		charge := &bucketCharge{s: s, action: action}
		defer charge.release()
		r = r.WithContext(context.WithValue(r.Context(), bucketChargeKey{}, charge))
		globalVars := make(map[string]string, len(vars))
		for k, v := range vars {
			globalVars[k] = v
		}
		globalVars["bucket"] = ""
		limited = mux.SetURLVars(r, globalVars)
	}
	response := &limitResponseWriter{ResponseWriter: w, denied: httptest.NewRecorder()}
	s.limit(func(w http.ResponseWriter, lr *http.Request) {
		response.allowed = true
		handler(w, mux.SetURLVars(lr, vars))
	}, action)(response, limited)
	if !response.allowed {
		w.Header().Del("Content-Length")
		var failure struct{ Code, Message string }
		if xml.Unmarshal(response.denied.Body.Bytes(), &failure) != nil || failure.Code == "" {
			failure.Code, failure.Message = "ThrottlingException", "request limit exceeded"
		}
		writeError(w, response.denied.Code, failure.Code, failure.Message)
	}
}

// limitError is a request a bucket's own limits turned away.
type limitError struct {
	status        int
	code, message string
}

func (e *limitError) Error() string { return e.message }

type bucketChargeKey struct{}

type limitDeferredKey struct{}

// bucketCharge charges a request's bucket limits once, from inside the
// handler, and holds them until limitRequest returns.
type bucketCharge struct {
	s        *Server
	action   string
	charged  bool
	rollback func()
}

func (c *bucketCharge) acquire(r *http.Request, bucket string) error {
	if c.charged {
		return nil
	}
	c.charged = true
	var errCode s3err.ErrorCode
	c.rollback, errCode = c.s.limitBucket(r, bucket, c.action)
	if errCode == s3err.ErrNone {
		return nil
	}
	apiErr := s3err.GetAPIError(errCode)
	return &limitError{status: apiErr.HTTPStatusCode, code: apiErr.Code, message: apiErr.Description}
}

func (c *bucketCharge) release() {
	if c.rollback != nil {
		c.rollback()
	}
}

// limitAuthorized charges bucket's own request limits for a caller the
// handler has just authorized on it. A request that is never authorized
// charges nothing there.
func limitAuthorized(r *http.Request, bucket string) error {
	if r.Context().Value(limitDeferredKey{}) != nil {
		return nil
	}
	if c, ok := r.Context().Value(bucketChargeKey{}).(*bucketCharge); ok {
		return c.acquire(r, bucket)
	}
	return nil
}

// limitAfterLaterCheck is r for a permission check that another check
// follows when more is true: the bucket is charged by the last check, so a
// request that one of them denies charges nothing.
func limitAfterLaterCheck(r *http.Request, more bool) *http.Request {
	if !more {
		return r
	}
	return r.WithContext(context.WithValue(r.Context(), limitDeferredKey{}, true))
}

type limitResponseWriter struct {
	http.ResponseWriter
	denied  *httptest.ResponseRecorder
	allowed bool
}

func (w *limitResponseWriter) WriteHeader(status int) {
	if w.allowed {
		w.ResponseWriter.WriteHeader(status)
	} else {
		w.denied.WriteHeader(status)
	}
}

func (w *limitResponseWriter) Write(body []byte) (int, error) {
	if w.allowed {
		return w.ResponseWriter.Write(body)
	}
	return w.denied.Write(body)
}

func (w *limitResponseWriter) Flush() {
	if w.allowed {
		if f, ok := w.ResponseWriter.(http.Flusher); ok {
			f.Flush()
		}
	}
}
