//go:build !windows

package main

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

// The child runs the actual command, not a second request-loop implementation.
func TestSnapshotOperationCLIObserverProcess(t *testing.T) {
	if os.Getenv("SW_BLOCK_SNAPSHOT_OBSERVER_CHILD") != "1" {
		return
	}
	if os.Getenv("SW_BLOCK_SNAPSHOT_OBSERVER_TLS") == "1" {
		chunkHTTPClient = &http.Client{Transport: interruptedSnapshotTLS{base: http.DefaultTransport}}
	}
	args := []string{"ops", "chunk", "snapshot", "--volume", "v1", "--status-addr", os.Getenv("SW_BLOCK_SNAPSHOT_OBSERVER_URL"), "--name", "s1", "--timeout", "5s"}
	os.Exit(run(args, os.Stdout, os.Stderr))
}

func TestSnapshotOperationCLIInterruptThenResumeUsesPrintedID(t *testing.T) {
	testSnapshotOperationCLIInterruptThenResume(t, false)
}

func TestSnapshotOperationCLIInterruptedTLSKeepsUnknownAndHandle(t *testing.T) {
	testSnapshotOperationCLIInterruptThenResume(t, true)
}

type interruptedSnapshotTLS struct{ base http.RoundTripper }

func (p interruptedSnapshotTLS) RoundTrip(r *http.Request) (*http.Response, error) {
	response, err := p.base.RoundTrip(r)
	if r.Method != http.MethodGet {
		return response, err
	}
	if response != nil {
		_ = response.Body.Close()
	}
	// The real GET has entered the server and is held until the parent's
	// SIGINT cancels its context. Deliver the certificate failure afterwards.
	return nil, x509.UnknownAuthorityError{Cert: &x509.Certificate{}}
}

func testSnapshotOperationCLIInterruptThenResume(t *testing.T, tlsFailure bool) {
	var mu sync.Mutex
	var ids []string
	var pollIDs []string
	observing := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodPost:
			var req struct {
				ID string `json:"requestID"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			mu.Lock()
			ids = append(ids, req.ID)
			mu.Unlock()
			w.Header().Set("Location", "/operations/"+req.ID)
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"operation_id": req.ID, "state": "running"})
		case http.MethodGet:
			id := strings.TrimPrefix(r.URL.Path, "/operations/")
			mu.Lock()
			pollIDs = append(pollIDs, id)
			resumed := len(ids) > 1
			mu.Unlock()
			if !resumed {
				select {
				case observing <- struct{}{}:
				default:
				}
				// An interrupted observer must drop this connection, not cancel or
				// re-admit the server operation with a fresh identity.
				<-r.Context().Done()
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"operation_id": id, "state": "succeeded", "result": json.RawMessage(published)})
		default:
			t.Errorf("observer must not cancel: %s", r.Method)
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	dir := t.TempDir()
	out, err := os.Create(filepath.Join(dir, "observer.stdout"))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	errs, err := os.Create(filepath.Join(dir, "observer.stderr"))
	if err != nil {
		t.Fatal(err)
	}
	defer errs.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSnapshotOperationCLIObserverProcess$", "-test.timeout=7s")
	cmd.Env = append(os.Environ(), "SW_BLOCK_SNAPSHOT_OBSERVER_CHILD=1", "SW_BLOCK_SNAPSHOT_OBSERVER_URL="+srv.URL)
	if tlsFailure {
		cmd.Env = append(cmd.Env, "SW_BLOCK_SNAPSHOT_OBSERVER_TLS=1")
	}
	cmd.Stdout, cmd.Stderr = out, errs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	joined := false
	defer func() {
		if !joined {
			_ = cmd.Process.Kill()
			<-done
		}
	}()
	select {
	case <-observing:
	case err := <-done:
		joined = true
		b, _ := os.ReadFile(errs.Name())
		t.Fatalf("CLI exited before observing the durable operation: err=%v stderr=%s", err, b)
	case <-ctx.Done():
		t.Fatal("CLI did not start bounded observation")
	}
	if err := cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	var observerErr error
	select {
	case observerErr = <-done:
		joined = true
	case <-ctx.Done():
		t.Fatal("interrupt did not stop the observer")
	}
	b, err := os.ReadFile(errs.Name())
	if err != nil {
		t.Fatal(err)
	}
	printed := regexp.MustCompile(`request id ([0-9a-f]{32}) `).FindAllStringSubmatch(string(b), -1)
	if len(printed) != 1 {
		t.Fatalf("one resumable printed ID required: %s", b)
	}
	id := printed[0][1]
	var exited *exec.ExitError
	if !errors.As(observerErr, &exited) || exited.ExitCode() != 3 {
		t.Fatalf("admitted interruption must remain unknown: exit=%v stderr=%s", observerErr, b)
	}
	result, err := os.ReadFile(out.Name())
	if err != nil {
		t.Fatal(err)
	}
	answer := chunkErrorOut(t, string(result))
	if answer.Code != "outcome_unknown" || !answer.Retryable || !strings.Contains(answer.Message, id) || !strings.Contains(answer.Message, srv.URL+"/operations/"+id) {
		t.Fatalf("admitted identity lost: %+v stderr=%s", answer, b)
	}
	code, stdout, stderr := runChunkWithin(t, 4*time.Second, "snapshot", "--volume", "v1", "--status-addr", srv.URL, "--name", "s1", "--request-id", id, "--timeout", "2s")
	mu.Lock()
	defer mu.Unlock()
	if code != 0 || len(ids) != 2 || ids[0] != id || ids[1] != id || !strings.Contains(stdout, `"headGen":4`) {
		t.Fatalf("resume must keep original ID %s: IDs=%v exit=%d stdout=%q stderr=%q", id, ids, code, stdout, stderr)
	}
	for _, got := range pollIDs {
		if got != id {
			t.Errorf("poll changed ID: got=%q want=%q", got, id)
		}
	}
}
