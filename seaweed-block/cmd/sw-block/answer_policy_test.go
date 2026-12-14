package main

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type lostRestoreAnswer struct {
	control.UnimplementedLifecycleServiceServer
	calls atomic.Int64
	id    atomic.Value
}

func TestChunkHTTPPostLostAnswerIsUnknown(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Close()
	}))
	defer server.Close()
	var out, diag bytes.Buffer
	exit := chunkPost("snapshot", server.URL, "/chunk/snapshot", time.Second, map[string]any{"requestID": "same-snapshot"}, &out, &diag)
	got := chunkErrorOut(t, out.String())
	if calls.Load() != 1 || exit != 3 || got.Code != "outcome_unknown" || !got.Retryable || !strings.Contains(got.Message, "replay key") {
		t.Fatalf("calls=%d exit=%d answer=%+v", calls.Load(), exit, got)
	}
}

func TestChunkHTTPRejectsAnUnlistedServerErrorCode(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"code":"unlisted_server_code","message":"retry this new error","retryable":true}`))
	}))
	defer server.Close()
	var out, diag bytes.Buffer
	exit := chunkPost("snapshot", server.URL, "/chunk/snapshot", time.Second, map[string]any{"requestID": "same-snapshot"}, &out, &diag)
	got := chunkErrorOut(t, out.String())
	if calls.Load() != 1 || exit != 3 || got.Code != "unsupported_error_code" || got.Retryable || !strings.Contains(got.Message, "unlisted") {
		t.Fatalf("calls=%d exit=%d answer=%+v", calls.Load(), exit, got)
	}
}

func (server *lostRestoreAnswer) CreateVolume(_ context.Context, req *control.CreateVolumeRequest) (*control.CreateVolumeResponse, error) {
	server.calls.Add(1)
	server.id.Store(req.GetCreateRequestId())
	return nil, status.Error(codes.Unavailable, "reply unavailable after request was received")
}

func TestRestoreUnavailableAfterSendIsUnknown(t *testing.T) {
	for _, env := range []string{link.EnvTLSCert, link.EnvTLSKey, link.EnvTLSCA} {
		t.Setenv(env, "")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	service := &lostRestoreAnswer{}
	server := link.NewServer(link.ServerConfig{})
	control.RegisterLifecycleServiceServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	var out, diag bytes.Buffer
	exit := runOpsChunk([]string{"restore", "--source", "source", "--target", "target", "--snapshot", "daily", "--request-id", "same-restore", "--master", listener.Addr().String(), "--timeout", "5s"}, &out, &diag)
	got := chunkErrorOut(t, out.String())
	if service.calls.Load() != 1 || service.id.Load() != "same-restore" || exit != 3 || got.Code != "outcome_unknown" || !got.Retryable || !strings.Contains(got.Message, "replay key") {
		t.Fatalf("calls=%d id=%v exit=%d answer=%+v", service.calls.Load(), service.id.Load(), exit, got)
	}
}
