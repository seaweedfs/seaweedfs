package answer_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"google.golang.org/grpc/status"
)

type countedTransport struct{ calls atomic.Int64 }

func (tr *countedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	tr.calls.Add(1)
	return nil, req.Context().Err()
}

func TestHTTPCancellationBeforeDispatchKeepsOperationPhase(t *testing.T) {
	for _, phase := range []answer.Phase{answer.Unsent, answer.PossiblyAdmitted} {
		for _, deadline := range []bool{false, true} {
			ctx, cancel := context.WithCancel(context.Background())
			cause := error(context.Canceled)
			if deadline {
				cancel()
				cause = errors.New("custom caller deadline")
				ctx, cancel = context.WithDeadlineCause(context.Background(), time.Now().Add(-time.Second), cause)
			} else {
				cancel()
			}
			tr := &countedTransport{}
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://unused.invalid", nil)
			_, err := answer.DoHTTP(&http.Client{Transport: tr}, req, phase)
			cancel()
			got, check := answer.PolicyOf(err, answer.Chunk)
			code, exit := "canceled", 1
			if deadline {
				code = "deadline_exceeded"
			}
			if phase == answer.PossiblyAdmitted {
				code, exit = "outcome_unknown", 3
			}
			if tr.calls.Load() != 0 || check != nil || got.Code != code || got.Exit != exit || !errors.Is(err, cause) {
				t.Fatalf("phase=%s deadline=%t dispatched=%d policy=%+v check=%v error=%v", phase, deadline, tr.calls.Load(), got, check, err)
			}
		}
	}
}

func TestHTTPAdapterKeepsAdmissionEvidence(t *testing.T) {
	t.Run("nothing sent", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodPost, "http://"+refusedTCPAddress, strings.NewReader("request"))
		if err != nil {
			t.Fatal(err)
		}
		// A destination port of zero cannot be a listening endpoint. Keeping
		// the target unavailable avoids the close/reallocate race of a
		// listener's former ephemeral port on a busy test host.
		_, err = answer.DoHTTP(&http.Client{Timeout: 5 * time.Second}, req, answer.Unsent)
		if !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatalf("fixture did not produce a refused TCP dial: %v", err)
		}
		if _, ok := status.FromError(err); ok {
			t.Fatal("an HTTP dial failure became a typed gRPC server answer", err)
		}
		got, check := answer.PolicyOf(err)
		if check != nil || got.Code != "remote_unavailable" || got.Exit != 75 || got.Retry != answer.Resend {
			t.Fatalf("policy=%+v check=%v error=%v", got, check, err)
		}
	})
	t.Run("poll dial cannot erase earlier admission", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodGet, "http://"+refusedTCPAddress, nil)
		_, err := answer.DoHTTP(&http.Client{Timeout: 5 * time.Second}, req, answer.PossiblyAdmitted)
		got, check := answer.PolicyOf(err)
		if check != nil || got.Code != "outcome_unknown" || got.Retry != answer.Recover {
			t.Fatalf("policy=%+v check=%v error=%v", got, check, err)
		}
	})
	t.Run("request received but answer lost", func(t *testing.T) {
		var calls atomic.Int64
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			io.Copy(io.Discard, r.Body)
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
		}))
		defer server.Close()
		req, err := http.NewRequest(http.MethodPost, server.URL, strings.NewReader("request"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = answer.DoHTTP(&http.Client{Timeout: 5 * time.Second}, req, answer.Unsent)
		got, check := answer.PolicyOf(err)
		if calls.Load() != 1 || check != nil || got.Code != "outcome_unknown" || got.Exit != 3 || got.Retry != answer.Recover {
			t.Fatalf("calls=%d policy=%+v check=%v error=%v", calls.Load(), got, check, err)
		}
	})
}

type getConnOnlyLostAnswerTransport struct{ inner http.RoundTripper }

func (tr getConnOnlyLostAnswerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// A custom transport supports one trace event but omits GotConn. Its real
	// request uses another context so native tracing cannot fill the gap.
	if trace := httptrace.ContextClientTrace(req.Context()); trace != nil && trace.GetConn != nil {
		trace.GetConn(req.URL.Host)
	}
	resp, err := tr.inner.RoundTrip(req.WithContext(context.Background()))
	if err != nil {
		return nil, err
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return nil, io.EOF // server answered; custom transport lost the answer
}

func TestHTTPPartialCustomTraceCannotProveUnsentAfterReceivedPOST(t *testing.T) {
	assertPartialHTTPTraceIsUnknown(t, false)
}

func TestHTTPRegisteredProtocolCannotProveUnsentAfterReceivedPOST(t *testing.T) {
	assertPartialHTTPTraceIsUnknown(t, true)
}

func TestHTTPOwnedTransportDoesNotInheritRegisteredDefault(t *testing.T) {
	var received atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, "received")
	}))
	defer server.Close()
	native := http.DefaultTransport.(*http.Transport).Clone()
	defer native.CloseIdleConnections()
	poisoned := &http.Transport{}
	poisoned.RegisterProtocol("http", getConnOnlyLostAnswerTransport{inner: native})
	previous := http.DefaultTransport
	http.DefaultTransport = poisoned
	t.Cleanup(func() { http.DefaultTransport = previous; poisoned.CloseIdleConnections() })
	client := &http.Client{Transport: answer.NewHTTPTransport(answer.HTTPPool{}), Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	req, _ := http.NewRequest(http.MethodPost, server.URL, strings.NewReader("one operation"))
	resp, err := answer.DoHTTP(client, req, answer.Unsent)
	if err != nil {
		t.Fatal("owned transport inherited the registered protocol:", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || string(body) != "received" || received.Load() != 1 {
		t.Fatalf("body=%q received=%d err=%v", body, received.Load(), err)
	}
}

func assertPartialHTTPTraceIsUnknown(t *testing.T, registered bool) {
	t.Helper()
	var received atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil || r.Method != http.MethodPost || string(raw) != "admit-once" {
			t.Errorf("receipt: method=%s body=%q error=%v", r.Method, raw, err)
		}
		received.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	native := http.DefaultTransport.(*http.Transport).Clone()
	defer native.CloseIdleConnections()
	var transport http.RoundTripper = getConnOnlyLostAnswerTransport{inner: native}
	if registered {
		outer := &http.Transport{}
		outer.RegisterProtocol("http", transport)
		defer outer.CloseIdleConnections()
		transport = outer
	}
	req, _ := http.NewRequest(http.MethodPost, server.URL, strings.NewReader("admit-once"))
	_, err := answer.DoHTTP(&http.Client{Transport: transport, Timeout: 5 * time.Second}, req, answer.Unsent)
	policy, check := answer.PolicyOf(err, answer.Chunk)
	if received.Load() != 1 || check != nil || policy.Code != "outcome_unknown" || policy.Exit != 3 || policy.Retry != answer.Recover {
		t.Fatalf("received=%d policy=%+v check=%v error=%v", received.Load(), policy, check, err)
	}
}
