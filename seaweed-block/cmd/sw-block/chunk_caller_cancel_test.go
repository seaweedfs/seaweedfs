package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health/grpc_health_v1"
)

func TestChunkCensusPreflightPreservesOpaqueContextCause(t *testing.T) {
	previous := checkSingleFiler
	t.Cleanup(func() { checkSingleFiler = previous })
	calls := 0
	checkSingleFiler = func(context.Context, chunkstore.Filer) error { calls++; return nil }
	for _, deadline := range []bool{false, true} {
		t.Run(fmt.Sprint("deadline=", deadline), func(t *testing.T) {
			cause := errors.New("opaque caller reason")
			var ctx context.Context
			if deadline {
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadlineCause(context.Background(), time.Now().Add(-time.Second), cause)
				defer cancel()
			} else {
				var cancel context.CancelCauseFunc
				ctx, cancel = context.WithCancelCause(context.Background())
				cancel(cause)
			}
			var out, diag bytes.Buffer
			exit := refuseUnlessSingleFilerWithin(ctx, "verify", nil, time.Second, &out, &diag)
			got := chunkErrorOut(t, out.String())
			code := "canceled"
			if deadline {
				code = "deadline_exceeded"
			}
			if exit != 1 || got.Code != code || got.Retryable != deadline {
				t.Fatalf("exit=%d answer=%+v", exit, got)
			}
			if calls != 0 {
				t.Fatalf("census calls=%d want zero", calls)
			}
		})
	}
}

// A real gRPC call canceled by its caller keeps a cancellation answer.
func TestChunkCallerCancelIsNotTransport(t *testing.T) {
	conn, err := link.Dial("127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{}, grpc.WaitForReady(true))
	t.Logf("canceled call: %v; transport=%t", err, chunkTransportFailure(err))
	if chunkTransportFailure(err) {
		t.Errorf("caller cancellation classified as a remote transport failure")
	}
	var out, diag bytes.Buffer
	if exit := chunkResult("snapshots", nil, err, &out, &diag); exit != chunkExitFailed {
		t.Fatalf("exit=%d", exit)
	}
	answer := chunkErrorOut(t, out.String())
	if answer.Code != "canceled" || answer.Retryable {
		t.Fatalf("canceled call: %+v", answer)
	}
}

func TestChunkCensusKeepsItsParentCancellationCause(t *testing.T) {
	previous := checkSingleFiler
	t.Cleanup(func() { checkSingleFiler = previous })
	checkSingleFiler = func(context.Context, chunkstore.Filer) error { return status.Error(codes.Canceled, "context canceled") }
	for _, tc := range []struct {
		name  string
		cause error
		code  string
		retry bool
	}{
		{"caller", context.Canceled, "canceled", false},
		{"deadline", context.DeadlineExceeded, "deadline_exceeded", true},
		{"pass silence", errVerifyStalled, "deadline_exceeded", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(context.Background())
			cancel(tc.cause)
			var out, diag bytes.Buffer
			if exit := refuseUnlessSingleFilerWithin(ctx, "verify", nil, time.Second, &out, &diag); exit != chunkExitFailed {
				t.Fatalf("exit=%d", exit)
			}
			var answer chunkErrBody
			if err := json.Unmarshal(out.Bytes(), &answer); err != nil || answer.Code != tc.code || answer.Retryable != tc.retry {
				t.Fatalf("answer=%+v error=%v", answer, err)
			}
		})
	}
}

func TestChunkCensusInternalWinnerSurvivesLaterCallerDeadline(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	client, err := chunkstore.DialSWFS(chunkstore.SWFSConfig{FilerGRPC: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	parent, stop := context.WithCancelCause(context.Background())
	defer stop(nil)
	previous := checkSingleFiler
	t.Cleanup(func() { checkSingleFiler = previous })
	checkSingleFiler = func(ctx context.Context, f chunkstore.Filer) error {
		err := previous(ctx, f)
		stop(context.DeadlineExceeded) // after the internal window's classified result
		return err
	}
	var out, diag bytes.Buffer
	exit := refuseUnlessSingleFilerWithin(parent, "verify", client, time.Millisecond, &out, &diag)
	answer := chunkErrorOut(t, out.String())
	if exit != 75 || answer.Code != "remote_unavailable" || !answer.Retryable {
		t.Fatalf("late caller overrode first internal expiry: %d %+v", exit, answer)
	}
}
