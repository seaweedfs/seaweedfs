package s3vectors

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

func TestVectorLimitsResolveResourcesAndPreserveBodies(t *testing.T) {
	s := NewServer(nil, headerAuth{}, nil)
	s.SetRegion("r")
	s.SetAccountID("a")
	for _, tc := range []struct {
		op, action string
		body       interface{}
	}{
		{"PutVectors", s3_constants.ACTION_WRITE, PutVectorsRequest{VectorBucketName: "embeddings", IndexName: "documents", Vectors: []*PutInputVector{{Key: "a", Data: &VectorData{Float32: []float32{1, 2}}}}}},
		{"QueryVectors", s3_constants.ACTION_READ, QueryVectorsRequest{IndexArn: s.indexArn("embeddings", "documents"), TopK: 1}},
		{"GetVectorBucket", s3_constants.ACTION_READ, GetVectorBucketRequest{VectorBucketArn: s.vectorBucketArn("embeddings")}},
	} {
		t.Run(tc.op, func(t *testing.T) {
			payload, err := json.Marshal(tc.body)
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(http.MethodPost, "/"+tc.op, bytes.NewReader(payload))
			var called bool
			var bucketCharged string
			s.SetLimiter(func(next http.HandlerFunc, action string) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					// The body-named bucket is charged only after authorization.
					if mux.Vars(r)["bucket"] != "" || action != tc.action {
						t.Fatalf("limit target %v, action %s", mux.Vars(r), action)
					}
					next(w, r)
				}
			})
			s.SetBucketLimiter(func(r *http.Request, bucket, action string) (func(), s3err.ErrorCode) {
				if action != tc.action {
					t.Fatalf("bucket limit action %s", action)
				}
				bucketCharged = bucket
				return func() {}, s3err.ErrNone
			})
			s.instrument(func(w http.ResponseWriter, r *http.Request) {
				s.limitRequest(func(w http.ResponseWriter, r *http.Request) {
					called = true
					var got json.RawMessage
					if err := readJSON(r, &got); err != nil || !bytes.Equal(got, payload) {
						t.Fatalf("handler body %s: %v", got, err)
					}
					if got := mux.Vars(r)["bucket"]; got != "embeddings" {
						t.Fatalf("handler bucket %q", got)
					}
					if err := limitAuthorized(r, mux.Vars(r)["bucket"]); err != nil {
						t.Fatal(err)
					}
				}, w, r)
			})(httptest.NewRecorder(), r)
			if !called || bucketCharged != "embeddings" {
				t.Fatalf("handler called %v, bucket charged %q", called, bucketCharged)
			}
		})
	}
}

func TestVectorLimitsReturnJSONWithoutCallingHandler(t *testing.T) {
	s := NewServer(nil, headerAuth{}, nil)
	s.SetLimiter(func(next http.HandlerFunc, action string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			s3err.WriteErrorResponse(w, r, s3err.ErrTooManyRequest)
		}
	})
	r := httptest.NewRequest(http.MethodPost, "/PutVectors", bytes.NewBufferString(`{"vectorBucketName":"embeddings","indexName":"documents"}`))
	w := httptest.NewRecorder()
	s.instrument(func(w http.ResponseWriter, r *http.Request) {
		s.limitRequest(func(http.ResponseWriter, *http.Request) { t.Fatal("rejected handler ran") }, w, r)
	})(w, r)
	var failure Error
	if json.Unmarshal(w.Body.Bytes(), &failure) != nil || failure.Code == "" || w.Code < http.StatusBadRequest || w.Header().Get("Content-Type") != "application/x-amz-json-1.1" {
		t.Fatalf("limit response: %d %v %s", w.Code, w.Header(), w.Body)
	}
}

func TestVectorLimitsIgnoreUnrelatedResourceFields(t *testing.T) {
	s := NewServer(nil, headerAuth{}, nil)
	for _, tc := range []struct{ op, body, bucket string }{
		{"PutVectors", `{"vectorBucketName":"bucket-a","indexName":"idx","resourceArn":"arn:aws:s3vectors:r:a:bucket/bucket-b"}`, "bucket-a"},
		{"PutVectors", `{"vectorBucketName":"bucket-a","indexName":"idx","resourceArn":{"ignored":true}}`, "bucket-a"},
		{"GetVectorBucket", `{"vectorBucketName":"bucket-a","indexArn":"invalid","indexName":42}`, "bucket-a"},
		{"CreateIndex", `{"vectorBucketName":"bucket-a","indexName":"idx","resourceArn":"ignored"}`, "bucket-a"},
		{"ListVectorBuckets", `{"vectorBucketName":"ignored","resourceArn":"ignored"}`, ""},
	} {
		t.Run(tc.op+tc.body, func(t *testing.T) {
			called := false
			s.SetLimiter(func(next http.HandlerFunc, action string) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					called = true
					// With no bucket limiter set, the limiter charges the bucket.
					if got := mux.Vars(r)["bucket"]; got != tc.bucket {
						t.Fatalf("limited bucket %q, want %q", got, tc.bucket)
					}
					next(w, r)
				}
			})
			r := httptest.NewRequest(http.MethodPost, "/"+tc.op, bytes.NewBufferString(tc.body))
			s.instrument(func(w http.ResponseWriter, r *http.Request) {
				s.limitRequest(func(w http.ResponseWriter, r *http.Request) {
					if got := mux.Vars(r)["bucket"]; got != tc.bucket {
						t.Fatalf("resolved bucket %q, want %q", got, tc.bucket)
					}
				}, w, r)
			})(httptest.NewRecorder(), r)
			if !called {
				t.Fatal("limiter was not invoked")
			}
		})
	}
}

func TestVectorLimitsCountChunkedBodyBytes(t *testing.T) {
	s := NewServer(nil, headerAuth{}, nil)
	body := `{"vectorBucketName":"embeddings","indexName":"documents"}`
	var got int64
	s.SetLimiter(func(next http.HandlerFunc, action string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) { got = r.ContentLength; next(w, r) }
	})
	r := httptest.NewRequest(http.MethodPost, "/PutVectors", bytes.NewBufferString(body))
	r.ContentLength = -1
	s.instrument(func(w http.ResponseWriter, r *http.Request) {
		s.limitRequest(func(http.ResponseWriter, *http.Request) {}, w, r)
	})(httptest.NewRecorder(), r)
	if got != int64(len(body)) {
		t.Fatalf("limited body length = %d, want %d", got, len(body))
	}
	if r.ContentLength != -1 {
		t.Fatal("mutated original request")
	}
}

// bodyAuth reads the body, as for a request that does not declare its hash, if
// the request has the header Read.
type bodyAuth struct{}

func (bodyAuth) DefaultAllow() bool { return true }
func (bodyAuth) AuthenticateRequest(r *http.Request) (string, interface{}, s3err.ErrorCode) {
	if r.Header.Get("Read") != "" {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			return "", nil, s3err.ErrInternalError
		}
		r.Body = io.NopCloser(bytes.NewReader(data))
	}
	if r.Header.Get("Deny") != "" {
		return "", nil, s3err.ErrSignatureDoesNotMatch
	}
	return "tester", nil, s3err.ErrNone
}

func TestVectorAdmissionBoundsRequestsAndBytes(t *testing.T) {
	ended, end := context.WithCancel(t.Context())
	end()
	for _, tc := range []struct {
		name            string
		requests, bytes int64
		chunked         bool
		refusal         string
	}{
		{"request count", 1, 100, false, context.Canceled.Error()},
		{"byte count", 2, 2, false, errRequestBodyTimeout.Error()},
		{"chunked body", 2, 2, true, errRequestBodyTimeout.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := NewServer(nil, bodyAuth{}, nil)
			server.SetRequestLimits(tc.requests, tc.bytes)
			started, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			handler := server.Auth(func(w http.ResponseWriter, r *http.Request) {
				if body, _ := io.ReadAll(r.Body); string(body) != "{}" {
					t.Errorf("the handler got the body %q", body)
				}
				if calls.Add(1) == 1 {
					close(started)
					<-release
				}
				w.WriteHeader(http.StatusNoContent)
			})
			serve := func(ctx context.Context, header string) (int, string) {
				r := httptest.NewRequest(http.MethodPost, "/PutVectors", strings.NewReader("{}")).WithContext(ctx)
				r.Header.Set(header, "true")
				if tc.chunked {
					r.ContentLength = -1
				}
				w := httptest.NewRecorder()
				handler(w, r)
				return w.Code, w.Body.String()
			}
			done := make(chan struct{})
			go func() { defer close(done); serve(t.Context(), "Read") }()
			<-started
			if code, body := serve(ended, "Read"); code != http.StatusRequestTimeout || calls.Load() != 1 || !strings.Contains(body, tc.refusal) {
				t.Errorf("a request over the limit: status %d, calls %d, %s", code, calls.Load(), body)
			}
			close(release)
			<-done
			if code, _ := serve(ended, "Deny"); code != http.StatusForbidden {
				t.Errorf("denied request: status %d", code)
			}
			if code, _ := serve(t.Context(), "Read"); code != http.StatusNoContent {
				t.Errorf("request after the others: status %d", code)
			}
		})
	}
}

// Bodies that are still on their way, more of them than there are slots and
// with more declared bytes than the limit, leave room for a complete request.
func TestVectorRequestsPassBodiesOnTheirWay(t *testing.T) {
	for _, header := range []string{"Read", "Declared"} {
		t.Run(header, func(t *testing.T) {
			server := NewServer(nil, bodyAuth{}, nil)
			server.SetRequestLimits(1, 1000)
			handler := server.Auth(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
			var slow sync.WaitGroup
			var senders []*io.PipeWriter
			for range 5 {
				sent, sender := io.Pipe()
				senders = append(senders, sender)
				r := httptest.NewRequest(http.MethodPost, "/PutVectors", sent)
				r.ContentLength = 400
				r.Header.Set(header, "true")
				slow.Go(func() { handler(httptest.NewRecorder(), r) })
				_, _ = sender.Write([]byte("{")) // returns once the server reads the body
			}
			r := httptest.NewRequest(http.MethodPost, "/PutVectors", strings.NewReader("{}"))
			r.Header.Set(header, "true")
			w := httptest.NewRecorder()
			handler(w, r)
			if w.Code != http.StatusNoContent {
				t.Errorf("status %d", w.Code)
			}
			for _, sender := range senders {
				sender.Close()
			}
			slow.Wait()
		})
	}
}

func TestVectorErrorResponsesEscapeHTML(t *testing.T) {
	payload := "<script>alert(1)</script>"
	for _, limited := range []bool{false, true} {
		server := NewServer(nil, headerAuth{}, nil)
		operation := payload
		body := `{}`
		if limited {
			operation = "QueryVectors"
			body = `{"vectorBucketName":"embeddings","indexName":"documents"}`
			server.SetLimiter(func(http.HandlerFunc, string) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(http.StatusTooManyRequests)
					_ = xml.NewEncoder(w).Encode(struct {
						XMLName       xml.Name `xml:"Error"`
						Code, Message string
					}{Code: "SlowDown", Message: payload})
				}
			})
		}
		router := mux.NewRouter()
		server.RegisterRoutes(router)
		request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
		request.Header.Set("X-Amz-Target", operation)
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)
		var failure Error
		if response.Code < 400 || json.Unmarshal(response.Body.Bytes(), &failure) != nil || !strings.Contains(failure.Message, payload) {
			t.Fatalf("error response lost message: %d %s", response.Code, response.Body)
		}
		if strings.Contains(response.Body.String(), "<") || response.Header().Get("X-Content-Type-Options") != "nosniff" || response.Header().Get("Content-Type") != "application/x-amz-json-1.1" {
			t.Fatalf("unsafe error response: %v %s", response.Header(), response.Body)
		}
	}
}
