package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// These are independent wire expectations at command entry boundaries, not
// expected values obtained by calling the policy being tested.
var entryRPCAnswers = []struct {
	name string
	kind codes.Code
	exit int
	text string
}{
	{"argument", codes.InvalidArgument, 2, "bad_request"},
	{"precondition", codes.FailedPrecondition, 1, "not_admitted"},
	{"permission", codes.PermissionDenied, 5, "not_authorized"},
	{"identity", codes.Unauthenticated, 5, "not_authorized"},
	{"data", codes.DataLoss, 4, "readout_unproven"},
	{"missing", codes.NotFound, 1, "not_found"},
	{"unsupported", codes.Unimplemented, 1, "unsupported"},
	{"connection_after_send", codes.Unavailable, 3, "outcome is unknown"},
}

func TestAnswerEntryRestoreFailureTable(t *testing.T) {
	for _, row := range entryRPCAnswers {
		t.Run(row.name, func(t *testing.T) {
			var calls atomic.Int32
			var received atomic.Pointer[control.CreateVolumeRequest]
			h, env, _, _ := restoreSetup(t, grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
				if strings.HasSuffix(info.FullMethod, "/CreateVolume") {
					calls.Add(1)
					q := req.(*control.CreateVolumeRequest)
					received.Store(&control.CreateVolumeRequest{VolumeId: q.VolumeId, SourceVolume: q.SourceVolume, SourceSnapshot: q.SourceSnapshot, CreateRequestId: q.CreateRequestId})
					return nil, status.Error(row.kind, "entry restore answer")
				}
				return next(ctx, req)
			}))
			code, _, diagnostic := runRestore(env, restoreArgs(h)...)
			if code != row.exit || !strings.Contains(diagnostic, row.text) || calls.Load() != 1 || h.called("enable") != 0 {
				t.Fatalf("exit=%d want=%d calls=%d started=%d: %s", code, row.exit, calls.Load(), h.called("enable"), diagnostic)
			}
			q := received.Load()
			if q == nil || q.VolumeId != "vol-r" || q.SourceVolume != "vol-a" || q.SourceSnapshot != "s1" || q.CreateRequestId != "restore-07b3764162e18f1c4ba7faad0d8c6360" {
				t.Fatalf("wire restore tuple/identity changed: %+v", q)
			}
			if row.exit == 3 && !strings.Contains(diagnostic, "to finish, run the same command:") {
				t.Fatalf("restore recovery lost: %s", diagnostic)
			}
		})
	}
}

func TestAnswerEntryPlacementFailureTable(t *testing.T) {
	for _, method := range []string{"RegisterWorkspaceBinding", "PlaceWorkspace"} {
		for _, row := range entryRPCAnswers {
			t.Run(method+"/"+row.name, func(t *testing.T) {
				var calls atomic.Int32
				h, env, _, _ := restoreSetup(t, grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
					if strings.HasSuffix(info.FullMethod, "/"+method) {
						calls.Add(1)
						return nil, status.Error(row.kind, "entry placement answer")
					}
					return next(ctx, req)
				}))
				code, _, diagnostic := runRestore(env, restoreArgs(h)...)
				if code != row.exit || !strings.Contains(diagnostic, row.text) || calls.Load() != 1 || h.called("enable") != 0 || !strings.Contains(diagnostic, abortCmd) {
					t.Fatalf("exit=%d want=%d calls=%d started=%d: %s", code, row.exit, calls.Load(), h.called("enable"), diagnostic)
				}
			})
		}
	}
}

func TestAnswerEntryBackupFailureTable(t *testing.T) {
	for _, row := range []struct {
		name, mode, text string
		exit             int
	}{
		{"definite_refusal", "refuse", "not_primary", 2},
		{"admitted_lost_answer", "async-gone", "outcome is unknown", 3},
		{"wrong_operation", "async-foreign", "outcome is unknown", 3},
		{"incomplete_success", "missing-headGen", "outcome is unknown", 3},
	} {
		t.Run(row.name, func(t *testing.T) {
			h := newFakeHost(t)
			env := h.env(t)
			holder := newSnapHolder(t)
			sourceEnv(t, env, "127.0.0.1:1", strings.TrimPrefix(holder.srv.URL, "http://"), true)
			holder.setMode(row.mode)
			code, _, diagnostic := runBackup(env, "vol-a", "--name", "n1")
			if code != row.exit || !strings.Contains(diagnostic, row.text) || holder.postCount() != 1 || !strings.Contains(diagnostic, "volume backup vol-a --name n1") {
				t.Fatalf("exit=%d want=%d posts=%d: %s", code, row.exit, holder.postCount(), diagnostic)
			}
			holder.mu.Lock()
			q := holder.lastRequest
			holder.mu.Unlock()
			if q.VolumeID != "vol-a" || q.Name != "n1" || q.RequestID != "backup-ba5271cb955c6497fcae4d87e745f030" {
				t.Fatalf("wire backup tuple/identity changed: %+v", q)
			}
		})
	}
}

type answerEntryCluster struct {
	control.UnimplementedClusterEvidenceServiceServer
	err   error
	calls atomic.Int32
}

func (s *answerEntryCluster) GetClusterStatus(context.Context, *control.GetClusterStatusRequest) (*control.ClusterStatusResponse, error) {
	s.calls.Add(1)
	return nil, s.err
}

func TestAnswerEntryShellInspectionFailureTable(t *testing.T) {
	for _, row := range entryRPCAnswers {
		t.Run(row.name, func(t *testing.T) {
			for _, key := range []string{"SW_BLOCK_TLS_CERT", "SW_BLOCK_TLS_KEY", "SW_BLOCK_TLS_CA"} {
				t.Setenv(key, "")
			}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			server := grpc.NewServer()
			fixture := &answerEntryCluster{err: status.Error(row.kind, "entry shell answer")}
			control.RegisterClusterEvidenceServiceServer(server, fixture)
			done := make(chan struct{})
			go func() { defer close(done); _ = server.Serve(listener) }()
			t.Cleanup(func() {
				server.Stop()
				_ = listener.Close()
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Error("inspection server did not join")
				}
			})
			var out, diagnostic bytes.Buffer
			code := run([]string{"shell", "-master", listener.Addr().String(), "-c", "cluster.status -o json"}, &out, &diagnostic)
			wantCode := row.text
			if row.kind == codes.Unavailable {
				wantCode = "outcome_unknown"
			}
			assertJSONEntryFailure(t, code, out.String(), diagnostic.String(), row.exit, wantCode)

			if code != row.exit || !strings.Contains(diagnostic.String(), row.text) || fixture.calls.Load() != 1 {
				t.Fatalf("exit=%d want=%d calls=%d out=%s: %s", code, row.exit, fixture.calls.Load(), &out, &diagnostic)
			}
		})
	}
}

func TestAnswerLegacyStopKeepsAcquiredCutHandle(t *testing.T) {
	for _, mode := range []string{"idless-refusal-after-progress", "unversioned-stalled-after-progress"} {
		t.Run(mode, func(t *testing.T) {
			h, env := startedHost(t, true)
			env.Poll = time.Millisecond
			h.cutMode.Store(mode)
			code, progress, diagnostic := runStop(env, stopOpts{Volume: "vol-a", Timeout: time.Second})
			if code != 2 || !strings.Contains(diagnostic, "outcome is unknown") || !strings.Contains(progress+diagnostic, "cut id c1") || h.posts.Load() != 1 || h.called("stop ") != 0 {
				t.Fatalf("legacy refusal must retain admitted cut and leave serving unchanged: exit=%d posts=%d output=%s %s", code, h.posts.Load(), progress, diagnostic)
			}
		})
	}
}

func TestAnswerLegacyPublicationUnknownNamesExistingTarget(t *testing.T) {
	for _, mode := range []string{"status_saved", "status_failed"} {
		t.Run(mode, func(t *testing.T) { testAnswerPublicationUnknownTarget(t, mode == "status_failed") })
	}
}

type answerEntryPublicationClient struct {
	*lifecycleOwnerTestClient
	failStatus      bool
	statusAttempts  int
	statusFailures  int
	attemptedRef    ops.OperatorObjectRef
	attemptedReason string
}

func (c *answerEntryPublicationClient) WriteFrontendPublicationStatus(ctx context.Context, ref ops.OperatorObjectRef, value ops.SwBlockFrontendPublicationCRDStatus) error {
	c.statusAttempts++
	c.attemptedRef, c.attemptedReason = ref, value.ReasonCode
	if c.failStatus && value.ReasonCode == "frontend_publication_runtime_failed" {
		c.statusFailures++
		return errors.New("status save failed")
	}
	return c.lifecycleOwnerTestClient.WriteFrontendPublicationStatus(ctx, ref, value)
}

func testAnswerPublicationUnknownTarget(t *testing.T, failStatus bool) {
	t.Helper()
	target := cmdFrontendPublicationFailbackExecutableTarget()
	client := &answerEntryPublicationClient{lifecycleOwnerTestClient: &lifecycleOwnerTestClient{frontendTargets: []ops.SwBlockFrontendPublicationObject{target}}, failStatus: failStatus}
	previous := opsFrontendPublicationExecutorClientFactory
	opsFrontendPublicationExecutorClientFactory = func() (ops.FrontendPublicationExecutorClient, error) { return client, nil }
	t.Cleanup(func() { opsFrontendPublicationExecutorClientFactory = previous })
	var received atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request ops.FrontendPublicationRuntimeRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.VolumeID != target.Spec.VolumeID {
			t.Errorf("request did not reach runtime: %+v %v", request, err)
			http.Error(w, "bad request", 400)
			return
		}
		received.Add(1)
		connection, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = connection.Close()
	}))
	t.Cleanup(server.Close)
	var out, diagnostic bytes.Buffer
	code := run([]string{"ops", "frontend-publication-executor", "--enable-execution", "--execution-policy", "--frontend-publication-runtime-url", server.URL, "--namespace", "kube-system"}, &out, &diagnostic)
	if code != 2 || received.Load() != 1 || !strings.Contains(diagnostic.String(), "outcome_unknown") || !strings.Contains(diagnostic.String(), target.Ref.Namespace+"/"+target.Ref.Name) || !strings.Contains(diagnostic.String(), target.Spec.VolumeID) {
		t.Fatalf("legacy outer refusal must keep inner unknown and existing target: exit=%d received=%d out=%s diagnostic=%s", code, received.Load(), &out, &diagnostic)
	}
	wantSaved, wantFailures := 1, 0
	if failStatus {
		wantSaved, wantFailures = 0, 1
	}
	if client.statusAttempts != 1 || client.attemptedRef != target.Ref || client.attemptedReason != "frontend_publication_runtime_failed" || client.statusFailures != wantFailures || len(client.frontendPublicationStatusWrites) != wantSaved {
		t.Fatalf("status branch not exercised: attempts=%d ref=%+v reason=%s failures=%d saved=%d wantFailures=%d wantSaved=%d", client.statusAttempts, client.attemptedRef, client.attemptedReason, client.statusFailures, len(client.frontendPublicationStatusWrites), wantFailures, wantSaved)
	}
	if failStatus {
		if !strings.Contains(diagnostic.String(), "status save failed") {
			t.Fatalf("status-write failure lost: %s", &diagnostic)
		}
	} else {
		saved := client.frontendPublicationStatusWrites[0]
		if saved.ref != target.Ref || saved.status.ReasonCode != "frontend_publication_runtime_failed" || strings.Contains(diagnostic.String(), "status save failed") {
			t.Fatalf("wrong saved status: %+v diagnostic=%s", saved, &diagnostic)
		}
	}
}
