package main

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type snapshotPollFailure struct {
	base    http.RoundTripper
	mode    string
	polls   *atomic.Int32
	invalid *atomic.Bool
}

func snapshotPollRequestError(r *http.Request) error {
	if r.Method == http.MethodPost {
		if r.URL.Path != "/chunk/snapshot" {
			return fmt.Errorf("wrong POST path: %s", r.URL.Path)
		}
		var body struct {
			ID string `json:"requestID"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			return err
		}
		if body.ID != "original" {
			return fmt.Errorf("changed replay ID: %s", body.ID)
		}
		return nil
	}
	if r.Method != http.MethodGet || r.URL.RequestURI() != "/operations/original" {
		return fmt.Errorf("wrong handle: %s %s", r.Method, r.URL.RequestURI())
	}
	return nil
}

func (p snapshotPollFailure) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method != http.MethodGet {
		return p.base.RoundTrip(r)
	}
	p.polls.Add(1)
	if snapshotPollRequestError(r) != nil {
		p.invalid.Store(true)
	}
	if p.mode == "tls" {
		return nil, x509.UnknownAuthorityError{Cert: &x509.Certificate{}}
	}
	if p.mode == "body-tls" {
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: pollCertificateBody{}, Request: r}, nil
	}
	return p.base.RoundTrip(r)
}

type pollCertificateBody struct{}

func (pollCertificateBody) Read([]byte) (int, error) {
	return 0, x509.UnknownAuthorityError{Cert: &x509.Certificate{}}
}
func (pollCertificateBody) Close() error { return nil }

// Each observer runs in an owned child: a polling regression cannot prevent
// the parent from joining it, nor restore a client while it is still in use.
func TestSnapshotAdmittedPollFailureKeepsOriginalOperation(t *testing.T) {
	for _, mode := range []string{"401", "403", "404", "409", "412", "428", "503", "tls", "body-tls", "success", "refused", "wrong-id"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSnapshotAdmittedPollChild$", "-test.count=1")
			cmd.Env = append(os.Environ(), "SWBLOCK_POLL_CONTROL="+mode)
			cmd.WaitDelay = time.Second
			output, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("bounded observer: %v (context %v): %s", err, ctx.Err(), output)
			}
		})
	}
}

func TestSnapshotAdmittedPollChild(t *testing.T) {
	mode := os.Getenv("SWBLOCK_POLL_CONTROL")
	if mode == "" {
		t.Skip("owned child only")
	}
	var posts, polls atomic.Int32
	var invalid atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := snapshotPollRequestError(r); err != nil {
			invalid.Store(true)
			http.Error(w, err.Error(), 400)
			return
		}
		if r.Method == http.MethodPost {
			posts.Add(1)
			w.Header().Set("Location", "/operations/original")
			w.WriteHeader(202)
			_ = json.NewEncoder(w).Encode(map[string]string{"operation_id": "original", "state": "running"})
			return
		}
		if mode == "success" || mode == "refused" || mode == "wrong-id" || mode == "loop" {
			id, state := "original", "succeeded"
			if mode == "wrong-id" {
				id = "changed"
			}
			if mode == "loop" {
				state = "running"
				fmt.Fprintln(os.Stderr, "poll-loop-entered")
			}
			if mode == "refused" {
				state = "refused"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"operation_id": id, "state": state, "result": map[string]bool{"ok": true}, "code": "not_admitted", "message": "definite operation refusal"})
			return
		}
		code, err := strconv.Atoi(mode)
		if err != nil {
			http.Error(w, "unexpected mode", 500)
			return
		}
		http.Error(w, "status read refused", code)
	}))
	defer server.Close()
	previous := chunkHTTPClient
	defer func() { chunkHTTPClient = previous }()
	chunkHTTPClient = &http.Client{Transport: snapshotPollFailure{base: http.DefaultTransport, mode: mode, polls: &polls, invalid: &invalid}}
	var out, diag bytes.Buffer
	exit := chunkObserveSnapshot(server.URL, time.Second, map[string]any{"requestID": "original"}, false, &out, &diag)
	if posts.Load() != 1 || polls.Load() != 1 || invalid.Load() {
		t.Fatalf("wire proof: posts=%d polls=%d invalid=%v", posts.Load(), polls.Load(), invalid.Load())
	}
	if mode == "success" {
		if exit != 0 || !strings.Contains(out.String(), `"ok":true`) {
			t.Fatalf("terminal success: exit=%d out=%s", exit, out.String())
		}
		return
	}
	body := chunkErrorOut(t, out.String())
	if mode == "refused" {
		if exit != 1 || body.Code != "not_admitted" || body.Retryable {
			t.Fatalf("terminal refusal: exit=%d answer=%+v", exit, body)
		}
		return
	}
	if exit != 3 || body.Code != "outcome_unknown" || !body.Retryable || !strings.Contains(body.Message, "replay key") || !strings.Contains(body.Message, "original") || posts.Load() != 1 || polls.Load() != 1 || invalid.Load() {
		t.Fatalf("exit=%d answer=%+v posts=%d polls=%d invalid=%v", exit, body, posts.Load(), polls.Load(), invalid.Load())
	}
}

func TestSnapshotPollWireControlRejectsChangedIdentityAndRoute(t *testing.T) {
	for _, row := range []struct{ method, path, body string }{
		{"POST", "/wrong", `{"requestID":"original"}`},
		{"POST", "/chunk/snapshot", `{"requestID":"changed"}`},
		{"GET", "/operations/changed", ""},
	} {
		req, _ := http.NewRequest(row.method, "http://example"+row.path, strings.NewReader(row.body))
		if err := snapshotPollRequestError(req); err == nil {
			t.Fatalf("wire control accepted %+v", row)
		}
	}
	for _, row := range []struct{ method, path, body string }{
		{"POST", "/chunk/snapshot", `{"requestID":"original"}`},
		{"GET", "/operations/original", ""},
	} {
		req, _ := http.NewRequest(row.method, "http://example"+row.path, strings.NewReader(row.body))
		if err := snapshotPollRequestError(req); err != nil {
			t.Fatal(err)
		}
	}
}

var _ io.ReadCloser = pollCertificateBody{}

// Negative control: an observer that never reaches a terminal state is killed
// and joined before any parent-side fixtures can be reclaimed.
func TestSnapshotPollWatchdogJoinsAnUnfinishedObserver(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSnapshotAdmittedPollChild$", "-test.count=1")
	cmd.Env = append(os.Environ(), "SWBLOCK_POLL_CONTROL=loop")
	cmd.WaitDelay = time.Second
	output, err := cmd.CombinedOutput()
	if ctx.Err() != context.DeadlineExceeded || err == nil || cmd.ProcessState == nil || !strings.Contains(string(output), "poll-loop-entered") {
		t.Fatalf("watchdog did not terminate and join: ctx=%v err=%v state=%v output=%s", ctx.Err(), err, cmd.ProcessState, output)
	}
}
