package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestReviewCompleteBodyKeepsStatusAndAdmission(t *testing.T) {
	for _, row := range []struct {
		name   string
		status int
		body   string
		exit   int
		code   string
	}{
		{"malformed-forbidden", 403, "{", 5, "not_authorized"},
		{"malformed-arguments", 400, "{", 2, "bad_request"},
		{"malformed-missing", 404, "{", 1, "not_found"},
		{"malformed-conflict", 409, "{", 3, "outcome_unknown"},
		{"malformed-rate-limit", 429, "{", 3, "outcome_unknown"},
		{"malformed-server", 500, "{", 3, "outcome_unknown"},
		{"malformed-gateway", 502, "{", 3, "outcome_unknown"},
		{"malformed-unavailable", 503, "{", 3, "outcome_unknown"},
		{"malformed-gateway-timeout", 504, "{", 3, "outcome_unknown"},
		{"empty-success", 204, "", 3, "outcome_unknown"},
		{"malformed-redirect", 302, "{", 3, "outcome_unknown"},
		{"oversized-forbidden", 403, "oversized", 5, "not_authorized"},
		{"oversized-conflict", 409, "oversized", 3, "outcome_unknown"},
		{"oversized-success", 200, "oversized", 3, "outcome_unknown"},
		{"oversized-admission", 202, "oversized", 3, "outcome_unknown"},
	} {
		t.Run(row.name, func(t *testing.T) {
			if row.body == "oversized" && testing.Short() {
				t.Skip("64 MiB production body limit: run in native qualification")
			}
			var posts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				w.WriteHeader(row.status)
				if row.body == "oversized" {
					_, _ = io.CopyN(w, repeatResponseByte{}, chunkResponseLimit+1)
				} else {
					fmt.Fprint(w, row.body)
				}
			}))
			defer srv.Close()
			var out, diag bytes.Buffer
			var admission snapshotCLIAdmission
			exit := chunkPost("snapshot", srv.URL, "/chunk/snapshot", 3*time.Second, map[string]any{"requestID": "original"}, &out, &diag, &admission)
			a := chunkErrorOut(t, out.String())
			if exit != row.exit || a.Code != row.code || posts.Load() != 1 || (row.exit == 3 && !a.Retryable) {
				t.Fatalf("exit=%d answer=%+v posts=%d stderr=%s", exit, a, posts.Load(), &diag)
			}
			if admission.Accepted {
				t.Fatalf("unusable response was accepted: answer=%+v admission=%+v", a, admission)
			}
			if row.body == "oversized" {
				want := fmt.Sprintf("HTTP %d response exceeds %d bytes; not relaying a truncated body", row.status, chunkResponseLimit)
				if !strings.Contains(a.Message, want) {
					t.Fatalf("oversized response was not observed: want diagnostic %q, answer=%+v stderr=%s", want, a, &diag)
				}
			}
		})
	}
}

type repeatResponseByte struct{}

func (repeatResponseByte) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 'x'
	}
	return len(p), nil
}

func TestReviewInvalidAdmissionKeepsOriginalRequest(t *testing.T) {
	for _, row := range []struct{ name, body, location string }{
		{"malformed", "{", "/operations/original"},
		{"wrong-id", `{"operation_id":"other","state":"running"}`, "/operations/other"},
		{"missing-location", `{"operation_id":"original","state":"running"}`, ""},
	} {
		t.Run(row.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", row.location)
				w.WriteHeader(202)
				fmt.Fprint(w, row.body)
			}))
			defer srv.Close()
			var out, diag bytes.Buffer
			var a snapshotCLIAdmission
			exit := chunkPost("snapshot", srv.URL, "/chunk/snapshot", 3*time.Second, map[string]any{"requestID": "original"}, &out, &diag, &a)
			got := chunkErrorOut(t, out.String())
			if exit != 3 || got.Code != "outcome_unknown" || !strings.Contains(got.Message, "original") || a.Accepted {
				t.Fatalf("exit=%d answer=%+v accepted=%v", exit, got, a.Accepted)
			}
		})
	}
}

func TestReviewUnsafeSnapshotLocationKeepsOriginalUnknown(t *testing.T) {
	var foreignGets atomic.Int32
	foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		foreignGets.Add(1)
		fmt.Fprint(w, `{"operation_id":"original","state":"succeeded","result":{"ok":true}}`)
	}))
	defer foreign.Close()
	for _, location := range []string{"%zz", foreign.URL + "/operations/original"} {
		t.Run(location, func(t *testing.T) {
			var posts, gets atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					gets.Add(1)
					http.Error(w, "unexpected poll", 500)
					return
				}
				posts.Add(1)
				w.Header().Set("Location", location)
				w.WriteHeader(202)
				fmt.Fprint(w, `{"operation_id":"original","state":"running"}`)
			}))
			defer srv.Close()
			var out, diag bytes.Buffer
			exit := chunkObserveSnapshot(srv.URL, 3*time.Second, map[string]any{"requestID": "original"}, false, &out, &diag)
			got := chunkErrorOut(t, out.String())
			if exit != 3 || got.Code != "outcome_unknown" || !got.Retryable || !strings.Contains(got.Message, "original") || !strings.Contains(got.Message, "--request-id") || posts.Load() != 1 || gets.Load() != 0 || foreignGets.Load() != 0 {
				t.Fatalf("exit=%d answer=%+v posts=%d polls=%d foreign=%d stderr=%s", exit, got, posts.Load(), gets.Load(), foreignGets.Load(), &diag)
			}
		})
	}
}

// An observed success without a usable result does not settle the original operation.
func TestReviewAdmittedMissingResultKeepsUnknown(t *testing.T) {
	for _, mode := range []string{"detach", "snapshot-admission", "snapshot-poll"} {
		t.Run(mode, func(t *testing.T) {
			var posts, gets atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					posts.Add(1)
				} else {
					gets.Add(1)
				}
				if mode == "detach" {
					fmt.Fprint(w, `{"apiVersion":1,"volumeID":"vol-a","headGen":0}`)
					return
				}
				w.Header().Set("Location", "/operations/original")
				if r.Method == http.MethodPost {
					w.WriteHeader(202)
					if mode == "snapshot-poll" {
						fmt.Fprint(w, `{"operation_id":"original","state":"running"}`)
						return
					}
				}
				fmt.Fprint(w, `{"operation_id":"original","state":"succeeded"}`)
			}))
			defer srv.Close()
			var out, diag bytes.Buffer
			var exit int
			if mode == "detach" {
				exit = chunkPlainDetachPost(srv.URL, "vol-a", time.Second, time.Time{}, map[string]any{"volumeID": "vol-a"}, &out, &diag)
			} else {
				exit = chunkObserveSnapshot(srv.URL, time.Second, map[string]any{"requestID": "original"}, false, &out, &diag)
			}
			got := chunkErrorOut(t, out.String())
			if exit != 3 || got.Code != "outcome_unknown" || !got.Retryable || posts.Load() != 1 {
				t.Fatalf("exit=%d answer=%+v posts=%d polls=%d stderr=%s", exit, got, posts.Load(), gets.Load(), &diag)
			}
			if mode != "detach" && (!strings.Contains(got.Message, "original") || !strings.Contains(got.Message, "--request-id")) {
				t.Fatalf("original recovery lost: %+v", got)
			}
			wantGets := int32(0)
			if mode == "snapshot-poll" {
				wantGets = 1
			}
			if gets.Load() != wantGets {
				t.Fatalf("polls=%d want=%d", gets.Load(), wantGets)
			}
		})
	}
}
