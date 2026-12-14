package main

import (
	"bytes"
	"context"
	"fmt"
	"google.golang.org/grpc"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type transportLookupStore struct {
	*memChunkStore
	failure error
	calls   *atomic.Int64
}

func (s transportLookupStore) LookupEntry(context.Context, string, string) (*filerpb.Entry, error) {
	s.calls.Add(1)
	return nil, s.failure
}

// Every ops chunk command that reaches a filer/master: resolve, lazy dial,
// topology census and metadata reads are separate boundaries. Restore is a
// single master RPC and never opens a filer. Holder-only HTTP commands are
// covered separately by TestOpsChunk_ErrorsAreJSONOnStdout.
func TestOpsChunkTransportFailureMatrix(t *testing.T) {
	for _, failure := range []struct {
		name string
		err  error
	}{
		{"unavailable", status.Error(codes.Unavailable, "connection refused")},
		{"rpc-deadline", status.Error(codes.DeadlineExceeded, "remote request expired")},
		{"rpc-canceled", status.Error(codes.Canceled, "RPC interrupted")},
		{"network", &net.OpError{Op: "dial", Net: "tcp", Err: fmt.Errorf("connection refused")}},
	} {
		for _, phase := range []string{"resolve", "dial", "census", "read", "restore", "reserve", "no-lease"} {
			for _, command := range []string{"snapshots", "show", "usage", "snapshot-delete", "retain", "retain-dry", "release", "volume-delete", "verify", "restore"} {
				if (phase == "reserve" || phase == "no-lease") && (command != "volume-delete" || failure.name == "network") {
					continue
				}
				if (command == "restore") != (phase == "restore") {
					continue
				}
				if phase == "census" && (command == "snapshots" || command == "show" || command == "usage" || command == "retain-dry") {
					continue
				}
				t.Run(failure.name+"/"+phase+"/"+command, func(t *testing.T) {
					fixtureErr := answer.Record(answer.Unsent, failure.err)
					mem := newMemChunkStore()
					useMemChunkStore(t, mem)
					v := cliVolume(t, mem, "transport-source", "daily")
					target := chunkstore.VolumeRef{Name: "target", ID: layout.VolumeID{2}}
					var args []string
					switch command {
					case "restore":
						args = cliArgs("restore", []string{"--source", v.Name, "--target", target.Name, "--snapshot", "daily"})
					case "release":
						args = cliArgs("release", volArgs("source", v), volArgs("target", target))
					case "snapshot-delete":
						args = cliArgs(command, volArgs("volume", v), []string{"--name", "daily"})
					case "volume-delete":
						args = cliArgs(command, volArgs("volume", v), []string{"--request-id", "delete", "--timeout", "20ms"})
					case "retain-dry":
						args = cliArgs("retain", volArgs("volume", v), []string{"--dry-run"})
					default:
						args = cliArgs(command, volArgs("volume", v))
					}
					var calls atomic.Int64
					switch phase {
					case "reserve", "no-lease":
						addr := startTransportAuthority(t, &transportAuthority{failure: failure.err, phase: phase, calls: &calls})
						args = cliArgs("volume-delete", volArgs("volume", v), []string{"--request-id", "delete", "--master", addr, "--timeout", "20ms"})

					case "resolve":
						resolveVolumeID = func(context.Context, string, string) (layout.VolumeID, error) {
							calls.Add(1)
							return layout.VolumeID{}, fixtureErr
						}
					case "dial":
						dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
							calls.Add(1)
							return nil, nil, fixtureErr
						}
					case "census":
						checkSingleFiler = func(context.Context, chunkstore.Filer) error {
							calls.Add(1)
							return fmt.Errorf("%w: configuration: %w", chunkstore.ErrNotSingleFiler, fixtureErr)
						}
					case "read":
						dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
							return transportLookupStore{mem, fixtureErr, &calls}, func() error { return nil }, nil
						}
					case "restore":
						restoreCreateRPC = func(context.Context, string, *control.CreateVolumeRequest) (*control.CreateVolumeResponse, error) {
							calls.Add(1)
							return nil, failure.err
						}
					}
					var out, diag bytes.Buffer
					exit := runOpsChunk(args, &out, &diag)
					e := chunkErrorOut(t, out.String())
					wantCode, wantRetry, wantExit := "remote_unavailable", true, 75
					if failure.name == "rpc-canceled" {
						wantCode, wantRetry, wantExit = "canceled", false, 1
					}
					if phase == "reserve" || phase == "no-lease" || phase == "restore" {
						// These are real server RPCs: the server received the
						// request before returning its ambiguous transport status.
						wantCode, wantRetry, wantExit = "outcome_unknown", true, 3
					}
					if calls.Load() == 0 || exit != wantExit || e.Code != wantCode || e.Retryable != wantRetry || (wantCode == codeUnavailableCLI && !strings.Contains(e.Message, "retry")) {
						t.Errorf("calls=%d exit=%d answer=%+v", calls.Load(), exit, e)
					}
				})
			}
		}
	}
}

// Exercise the real lazy gRPC client and census wrapper, not a seam returning
// an already-classified error. No process is listening at this address.
func TestOpsChunkVerifyUnreachableCensusPreservesTransport(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	// Bound the real census call separately from the pass inactivity window,
	// so the test observes the unreachable remote, not a racing pass cancel.
	previousCheck := checkSingleFiler
	t.Cleanup(func() { checkSingleFiler = previousCheck })
	checkSingleFiler = func(ctx context.Context, f chunkstore.Filer) error {
		call, cancel := context.WithTimeoutCause(ctx, 50*time.Millisecond, chunkstore.ErrSingleFilerWindowExpired)
		defer cancel()
		return previousCheck(call, f)
	}
	code, out, _ := runChunk("verify", "--volume", "v1", "--chunk-filer", addr, "--timeout", "5s")
	e := chunkErrorOut(t, out)
	if code != 75 || e.Code != "remote_unavailable" || !e.Retryable {
		t.Fatalf("exit=%d answer=%+v", code, e)
	}
}

type transportAuthority struct {
	control.UnimplementedLifecycleServiceServer
	failure error
	phase   string
	calls   *atomic.Int64
}

func (s *transportAuthority) ReserveVolumeDeletion(context.Context, *control.MarkVolumeDeletingRequest) (*control.MarkVolumeDeletingResponse, error) {
	if s.phase == "reserve" {
		s.calls.Add(1)
		return nil, s.failure
	}
	return &control.MarkVolumeDeletingResponse{Known: true}, nil
}
func (s *transportAuthority) CheckVolumeNoLiveLease(context.Context, *control.MarkVolumeDeletingRequest) (*control.MarkVolumeDeletingResponse, error) {
	s.calls.Add(1)
	return nil, s.failure
}
func startTransportAuthority(t *testing.T, s *transportAuthority) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	control.RegisterLifecycleServiceServer(server, s)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}
