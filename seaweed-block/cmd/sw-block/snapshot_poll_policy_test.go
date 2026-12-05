package main

import (
	"bytes"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type snapshotPollFailure struct {
	base  http.RoundTripper
	tls   bool
	polls *atomic.Int32
}

func (p snapshotPollFailure) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method != http.MethodGet {
		return p.base.RoundTrip(r)
	}
	p.polls.Add(1)
	if p.tls {
		return nil, x509.UnknownAuthorityError{Cert: &x509.Certificate{}}
	}
	return &http.Response{StatusCode: 503, Header: make(http.Header), Body: http.NoBody, Request: r}, nil
}
func TestSnapshotAdmittedPollFailureKeepsOriginalOperation(t *testing.T) {
	for _, tls := range []bool{false, true} {
		t.Run(map[bool]string{false: "http503", true: "tls"}[tls], func(t *testing.T) {
			var posts, polls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				w.Header().Set("Location", "/operations/original")
				w.WriteHeader(202)
				_ = json.NewEncoder(w).Encode(map[string]string{"operation_id": "original", "state": "running"})
			}))
			defer server.Close()
			previous := chunkHTTPClient
			t.Cleanup(func() { chunkHTTPClient = previous })
			chunkHTTPClient = &http.Client{Transport: snapshotPollFailure{base: server.Client().Transport, tls: tls, polls: &polls}}
			// httptest's client uses the default native transport when Transport is nil.
			if p := chunkHTTPClient.Transport.(snapshotPollFailure); p.base == nil {
				p.base = http.DefaultTransport
				chunkHTTPClient.Transport = p
			}
			var out, diag bytes.Buffer
			exit := chunkObserveSnapshot(server.URL, time.Second, map[string]any{"requestID": "original"}, false, &out, &diag)
			body := chunkErrorOut(t, out.String())
			if exit != 3 || body.Code != "outcome_unknown" || !strings.Contains(body.Message, "replay key") || posts.Load() != 1 || polls.Load() != 1 {
				t.Fatalf("exit=%d answer=%+v posts=%d polls=%d", exit, body, posts.Load(), polls.Load())
			}
		})
	}
}
