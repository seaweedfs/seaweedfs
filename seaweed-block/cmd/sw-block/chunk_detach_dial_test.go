package main

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
)

// Exercise the owned native dial path, not a caller-supplied transport whose
// partial tracing cannot establish whether the request was sent.
func installRefusedHolderDial(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	old := chunkHTTPClient
	chunkHTTPClient = &http.Client{}
	t.Cleanup(func() { chunkHTTPClient = old })
	return "http://" + addr
}

func TestPlainDetachRefusedDialIsRemoteUnavailable(t *testing.T) {
	addr := installRefusedHolderDial(t)
	code, out, errOut := runChunk("detach", "--plain", "--volume", "v1", "--status-addr", addr)
	e := chunkErrorOut(t, out)
	if code != 75 || e.Code != codeUnavailableCLI || !e.Retryable || strings.Contains(errOut, "outcome_unknown") {
		t.Fatalf("refused dial: exit=%d stdout=%s stderr=%s", code, out, errOut)
	}
}

func TestPlainDetachLostAnswerAfterSendStaysUnknown(t *testing.T) {
	var posts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("unexpected method %s", r.Method)
		}
		_, _ = io.Copy(io.Discard, r.Body)
		posts.Add(1)
		c, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = c.Close() // The request arrived; its outcome cannot be inferred from EOF.
	}))
	defer srv.Close()
	code, out, _ := runChunk("detach", "--plain", "--volume", "v1", "--status-addr", srv.URL)
	if code != chunkExitUnknown || chunkErrorOut(t, out).Code != "outcome_unknown" || posts.Load() != 1 {
		t.Fatalf("lost reply: exit=%d posts=%d out=%s", code, posts.Load(), out)
	}
}

func TestPlainDetachPollDialFailureKeepsAdmittedOutcomeUnknown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		posts, polls := 0, 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPost {
				posts++
				return cutPollReply(202, `{"apiVersion":1,"code":"in_progress","cutID":"d1","sequence":1}`), nil
			}
			polls++
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		})
		code, out, _ := runChunk("detach", "--plain", "--volume", "v1", "--status-addr", "http://holder", "--timeout", "1ms")
		if code != chunkExitUnknown || chunkErrorOut(t, out).Code != "outcome_unknown" || posts != 1 || polls == 0 {
			t.Fatalf("admitted detach: exit=%d posts=%d polls=%d out=%s", code, posts, polls, out)
		}
	})
}
