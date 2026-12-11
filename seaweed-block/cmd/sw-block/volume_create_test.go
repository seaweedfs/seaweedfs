package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The S1 command's public seam: a running master's existing lifecycle and
// workspace RPCs. This receiver checks the operator's intent, not private CLI
// functions. No test-only command implementation stands in for the command.
type createAndPlaceReceiver struct {
	control.UnimplementedLifecycleServiceServer
	control.UnimplementedWorkspaceServiceServer
	mu               sync.Mutex
	calls            []string
	failStep         string
	failErr          error
	createReply      func(*control.CreateVolumeResponse)
	bindReply        func(*control.WorkspaceBinding)
	consumeBudget    bool
	createDeadline   time.Time
	deadlineMismatch atomic.Bool
}

func (s *createAndPlaceReceiver) CreateVolume(ctx context.Context, q *control.CreateVolumeRequest) (*control.CreateVolumeResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if q.GetVolumeId() != "new-volume" || q.GetSizeBytes() != 268435456 || q.GetReplicationFactor() != 1 || q.GetProtocol() != "nvme" || q.GetFrontendTransport() != "tcp" || q.GetSourceVolume() != "" || q.GetSourceSnapshot() != "" || q.GetCreateRequestId() != "" {
		return nil, status.Error(codes.InvalidArgument, "wrong ordinary RF1 create intent")
	}
	s.calls = append(s.calls, "create")
	if s.failStep == "create" {
		return nil, s.failErr
	}
	v := &control.CreateVolumeResponse{VolumeId: q.VolumeId, SizeBytes: q.SizeBytes, ReplicationFactor: 1, Protocol: "nvme", FrontendTransport: "tcp", LayoutId: "1234567890abcdef1234567890abcdef", BlockSize: 4096, ChunkBytes: 4194304, StoreReady: true}
	if s.createReply != nil {
		s.createReply(v)
	}
	if s.consumeBudget {
		deadline, ok := ctx.Deadline()
		if !ok {
			return nil, status.Error(codes.FailedPrecondition, "missing create deadline")
		}
		s.createDeadline = deadline
		timer := time.NewTimer(time.Until(deadline) - 100*time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	return v, nil
}

func (s *createAndPlaceReceiver) RegisterWorkspaceBinding(ctx context.Context, q *control.WorkspaceBinding) (*control.WorkspaceBinding, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !reflect.DeepEqual(s.calls, []string{"create"}) || q.GetVolumeId() != "new-volume" || q.GetServerId() != "registered-host" || q.GetDataAddr() != "192.0.2.10:9201" || q.GetCtrlAddr() != "192.0.2.10:9202" || q.GetRetired() {
		return nil, status.Error(codes.FailedPrecondition, "binding must follow store-ready create with exact endpoints")
	}
	s.calls = append(s.calls, "bind")
	if s.failStep == "bind" {
		return nil, s.failErr
	}
	if s.bindReply != nil {
		s.bindReply(q)
	}
	if s.consumeBudget {
		deadline, ok := ctx.Deadline()
		if !ok || deadline.Sub(s.createDeadline).Abs() > 25*time.Millisecond {
			s.deadlineMismatch.Store(true)
			return nil, status.Error(codes.FailedPrecondition, "whole-operation deadline reset")
		}
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	return q, nil
}

func (s *createAndPlaceReceiver) PlaceWorkspace(_ context.Context, q *control.WorkspacePlacement) (*control.WorkspaceEmpty, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !reflect.DeepEqual(s.calls, []string{"create", "bind"}) || q.GetVolumeId() != "new-volume" || q.GetServerId() != "registered-host" || q.GetReplicaId() != "r1" {
		return nil, status.Error(codes.FailedPrecondition, "placement must follow the exact prepared binding")
	}
	s.calls = append(s.calls, "place")
	if s.failStep == "place" {
		return nil, s.failErr
	}
	return &control.WorkspaceEmpty{}, nil
}

func serveCreateAndPlace(t *testing.T, s *createAndPlaceReceiver) string {
	t.Helper()
	for _, key := range []string{"SW_BLOCK_TLS_CERT", "SW_BLOCK_TLS_KEY", "SW_BLOCK_TLS_CA"} {
		t.Setenv(key, "")
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	control.RegisterLifecycleServiceServer(server, s)
	control.RegisterWorkspaceServiceServer(server, s)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)
	return lis.Addr().String()
}

func createAndPlaceArgs(master string) []string {
	return []string{"ops", "volume", "create", "--master", master, "--size-bytes", "268435456", "--protocol", "nvme", "--transport", "tcp", "--server-id", "registered-host", "--replica-id", "r1", "--data-addr", "192.0.2.10:9201", "--ctrl-addr", "192.0.2.10:9202", "--timeout", "5s", "new-volume"}
}

func TestOpsVolumeCreateAndPlaceWithoutMasterRestart(t *testing.T) {
	s := &createAndPlaceReceiver{}
	addr := serveCreateAndPlace(t, s)
	var out, errout bytes.Buffer
	code := run(createAndPlaceArgs(addr), &out, &errout)
	if code != 0 {
		t.Fatalf("online create-and-place: exit=%d stdout=%q stderr=%q", code, &out, &errout)
	}
	if !strings.Contains(out.String(), `"status":"placement_recorded"`) || strings.Contains(out.String(), `"serving"`) {
		t.Fatalf("success must describe placement only: %s", &out)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !reflect.DeepEqual(s.calls, []string{"create", "bind", "place"}) {
		t.Fatalf("master RPCs=%v; want one create, binding, placement on the running master", s.calls)
	}
}

func TestOpsVolumeCreateDefaultsToSupportedNVMeTCP(t *testing.T) {
	s := &createAndPlaceReceiver{}
	all := createAndPlaceArgs(serveCreateAndPlace(t, s))
	var args []string
	for i := 0; i < len(all); i++ {
		if all[i] == "--protocol" || all[i] == "--transport" {
			i++
			continue
		}
		args = append(args, all[i])
	}
	var out, errout bytes.Buffer
	if code := run(args, &out, &errout); code != 0 {
		t.Fatalf("default must create supported nvme/tcp: exit=%d out=%q err=%q", code, &out, &errout)
	}
}

func TestOpsVolumeCreateUsesOneDeadlineAcrossSteps(t *testing.T) {
	s := &createAndPlaceReceiver{consumeBudget: true}
	args := createAndPlaceArgs(serveCreateAndPlace(t, s))
	for i := range args {
		if args[i] == "--timeout" {
			args[i+1] = "1s"
		}
	}
	var out, errout bytes.Buffer
	if code := run(args, &out, &errout); code != 75 || out.Len() != 0 || s.deadlineMismatch.Load() {
		t.Fatalf("whole-operation budget: code=%d out=%q err=%q reset=%v", code, &out, &errout, s.deadlineMismatch.Load())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !reflect.DeepEqual(s.calls, []string{"create", "bind"}) {
		t.Fatalf("expired command reached another step: %v", s.calls)
	}
}

func TestOpsVolumeCreateStopsAfterRefusedOrUnknownStep(t *testing.T) {
	for i, step := range []string{"create", "bind", "place"} {
		for _, tc := range []struct {
			code    codes.Code
			exit    int
			outcome string
		}{
			{codes.FailedPrecondition, 78, "refused"}, {codes.Unavailable, 75, "unknown"}, {codes.DeadlineExceeded, 75, "unknown"},
		} {
			t.Run(step+"/"+tc.code.String(), func(t *testing.T) {
				s := &createAndPlaceReceiver{failStep: step, failErr: status.Error(tc.code, "injected")}
				addr := serveCreateAndPlace(t, s)
				var out, errout bytes.Buffer
				code := run(createAndPlaceArgs(addr), &out, &errout)
				if code != tc.exit || out.Len() != 0 || !strings.Contains(errout.String(), tc.outcome) {
					t.Fatalf("code=%d out=%q err=%q", code, &out, &errout)
				}
				s.mu.Lock()
				defer s.mu.Unlock()
				if !reflect.DeepEqual(s.calls, []string{"create", "bind", "place"}[:i+1]) {
					t.Fatalf("continued after %s: %v", step, s.calls)
				}
			})
		}
	}
}

// A binding or placement refused after CreateVolume succeeded leaves the
// created record: the refusal says so and names the identical retry, so an
// operator does not move to a new name and orphan it.
func TestOpsVolumeCreateRefusalAfterCreateNamesTheIdenticalRetry(t *testing.T) {
	for _, step := range []string{"bind", "place"} {
		s := &createAndPlaceReceiver{failStep: step, failErr: status.Error(codes.FailedPrecondition, "injected")}
		addr := serveCreateAndPlace(t, s)
		var out, errout bytes.Buffer
		code := run(createAndPlaceArgs(addr), &out, &errout)
		if code != 78 || !strings.Contains(errout.String(), "earlier steps may remain recorded; retry the identical name, geometry and placement") {
			t.Fatalf("%s refused: code=%d err=%q", step, code, &errout)
		}
	}
	s := &createAndPlaceReceiver{failStep: "create", failErr: status.Error(codes.FailedPrecondition, "injected")}
	addr := serveCreateAndPlace(t, s)
	var out, errout bytes.Buffer
	if code := run(createAndPlaceArgs(addr), &out, &errout); code != 78 || strings.Contains(errout.String(), "earlier steps may remain recorded") {
		t.Fatalf("a refused create claims earlier steps: code=%d err=%q", code, &errout)
	}
}

func TestOpsVolumeCreateRefusesUnreadyOrMismatchedAnswers(t *testing.T) {
	for _, tc := range []struct {
		name   string
		create func(*control.CreateVolumeResponse)
		bind   func(*control.WorkspaceBinding)
		exit   int
		calls  []string
	}{
		{"not-ready", func(v *control.CreateVolumeResponse) { v.StoreReady = false }, nil, 75, []string{"create"}},
		{"foreign-volume", func(v *control.CreateVolumeResponse) { v.VolumeId = "other" }, nil, 78, []string{"create"}},
		{"invalid-layout", func(v *control.CreateVolumeResponse) { v.LayoutId = "bad" }, nil, 78, []string{"create"}},
		{"geometry", func(v *control.CreateVolumeResponse) { v.SizeBytes = 4096 }, nil, 78, []string{"create"}},
		{"replicated", func(v *control.CreateVolumeResponse) { v.ReplicationFactor = 3 }, nil, 78, []string{"create"}},
		{"foreign-binding", nil, func(v *control.WorkspaceBinding) { v.ServerId = "other" }, 78, []string{"create", "bind"}},
		{"retired-binding", nil, func(v *control.WorkspaceBinding) { v.Retired = true }, 78, []string{"create", "bind"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &createAndPlaceReceiver{createReply: tc.create, bindReply: tc.bind}
			addr := serveCreateAndPlace(t, s)
			var out, errout bytes.Buffer
			code := run(createAndPlaceArgs(addr), &out, &errout)
			if code != tc.exit || out.Len() != 0 {
				t.Fatalf("code=%d out=%q err=%q", code, &out, &errout)
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			if !reflect.DeepEqual(s.calls, tc.calls) {
				t.Fatalf("continued after bad answer: %v", s.calls)
			}
		})
	}
}

func TestOpsVolumeCreateValidatesBeforeAnyRPC(t *testing.T) {
	for _, tc := range []struct{ flag, value string }{
		{"--size-bytes", "0"}, {"--size-bytes", "4097"}, {"--protocol", "other"}, {"--transport", "other"},
		{"--server-id", ""}, {"--replica-id", ""}, {"--data-addr", "bad"}, {"--ctrl-addr", "192.0.2.10:9201"}, {"--timeout", "0s"},
	} {
		t.Run(tc.flag+tc.value, func(t *testing.T) {
			s := &createAndPlaceReceiver{}
			args := createAndPlaceArgs(serveCreateAndPlace(t, s))
			for i := range args {
				if args[i] == tc.flag {
					args[i+1] = tc.value
					break
				}
			}
			var out, errout bytes.Buffer
			if code := run(args, &out, &errout); code != 2 || out.Len() != 0 {
				t.Fatalf("code=%d out=%q err=%q", code, &out, &errout)
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			if len(s.calls) != 0 {
				t.Fatalf("invalid arguments wrote remote state: %v", s.calls)
			}
		})
	}
}

func TestOpsVolumeCreateAndPlaceRetriesAgainstRunningMaster(t *testing.T) {
	for _, lostReply := range []string{control.LifecycleService_CreateVolume_FullMethodName, control.WorkspaceService_RegisterWorkspaceBinding_FullMethodName, control.WorkspaceService_PlaceWorkspace_FullMethodName} {
		t.Run(lostReply, func(t *testing.T) { testCreateAndPlaceLostReply(t, lostReply) })
	}
}

func testCreateAndPlaceLostReply(t *testing.T, lostReply string) {
	t.Helper()
	for _, key := range []string{"SW_BLOCK_TLS_CERT", "SW_BLOCK_TLS_KEY", "SW_BLOCK_TLS_CA"} {
		t.Setenv(key, "")
	}
	var dropped atomic.Bool
	var bindingCalls, placementCalls atomic.Int32
	// Lose the answer AFTER the real receiver commits. The client must stop,
	// then an identical invocation must settle by the receiver's idempotence.
	loseAnswer := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod == control.WorkspaceService_RegisterWorkspaceBinding_FullMethodName {
			bindingCalls.Add(1)
		}
		if info.FullMethod == control.WorkspaceService_PlaceWorkspace_FullMethodName {
			placementCalls.Add(1)
		}
		reply, err := handler(ctx, req)
		if err == nil && info.FullMethod == lostReply && dropped.CompareAndSwap(false, true) {
			return nil, status.Error(codes.Unavailable, "answer lost after commit")
		}
		return reply, err
	}
	h, stop := startDeleteMaster(t, master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(), WorkspaceRPC: true,
		LifecycleProductLoop: true,
		ServerOptions:        []grpc.ServerOption{grpc.ChainUnaryInterceptor(loseAnswer)},
		WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) {
			return authority.WorkspaceHead{}, fmt.Errorf("create-and-place must not inspect a holder HEAD")
		},
	})
	defer stop()
	if _, err := h.Lifecycle().Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "registered-host", DataAddr: "192.0.2.10:9201", CtrlAddr: "192.0.2.10:9202"}); err != nil {
		t.Fatal(err)
	}
	args := createAndPlaceArgs(h.Addr())
	var interrupted, diagnostics bytes.Buffer
	if code := run(args, &interrupted, &diagnostics); code != 75 || interrupted.Len() != 0 || !dropped.Load() {
		t.Fatalf("lost answer: code=%d out=%q err=%q", code, &interrupted, &diagnostics)
	}
	if lostReply == control.LifecycleService_CreateVolume_FullMethodName && bindingCalls.Load() != 0 || lostReply != control.WorkspaceService_PlaceWorkspace_FullMethodName && placementCalls.Load() != 0 {
		t.Fatal("continued after unknown outcome")
	}
	before, err := lifecycleClient(t, h.Addr()).GetVolume(context.Background(), &control.GetLifecycleVolumeRequest{VolumeId: "new-volume"})
	if err != nil || !before.GetStoreReady() {
		t.Fatalf("create was not committed before lost answer: %v %v", before, err)
	}
	var first string
	for i := 0; i < 2; i++ {
		var out, errout bytes.Buffer
		if code := run(args, &out, &errout); code != 0 {
			t.Fatalf("attempt %d: exit=%d out=%q err=%q", i, code, &out, &errout)
		}
		if i == 0 {
			first = out.String()
		} else if out.String() != first {
			t.Fatalf("retry changed result: %s -> %s", first, &out)
		}
	}
	v, err := lifecycleClient(t, h.Addr()).GetVolume(context.Background(), &control.GetLifecycleVolumeRequest{VolumeId: "new-volume"})
	if err != nil || !v.GetStoreReady() || v.GetSizeBytes() != 268435456 || v.GetReplicationFactor() != 1 || v.GetLayoutId() != before.GetLayoutId() {
		t.Fatalf("master volume=%v err=%v", v, err)
	}
	// Changing the desired placement cannot overwrite the recorded placement.
	for i := range args {
		if args[i] == "--replica-id" {
			args[i+1] = "r2"
		}
	}
	var out, errout bytes.Buffer
	if code := run(args, &out, &errout); code != 78 || out.Len() != 0 {
		t.Fatalf("conflicting placement: code=%d out=%q err=%q", code, &out, &errout)
	}
	p, ok := h.Lifecycle().Placements.GetPlacementSnapshot("new-volume")
	if !ok || len(p.Slots) != 1 || p.Slots[0].ServerID != "registered-host" || p.Slots[0].ReplicaID != "r1" || p.Slots[0].DataAddr != "192.0.2.10:9201" || p.Slots[0].CtrlAddr != "192.0.2.10:9202" {
		t.Fatalf("refused conflict changed original placement: %+v", p)
	}
	args[len(args)-1] = "too-large"
	for i := range args {
		if args[i] == "--size-bytes" {
			args[i+1] = "1099511631872" // 1 TiB + 4 KiB
		}
	}
	beforeBindings := bindingCalls.Load()
	out.Reset()
	errout.Reset()
	if code := run(args, &out, &errout); code != 78 || !strings.Contains(errout.String(), "exceeds the maximum of 1099511627776 bytes") || out.Len() != 0 {
		t.Fatalf("size refusal: code=%d out=%q err=%q", code, &out, &errout)
	}
	if bindingCalls.Load() != beforeBindings {
		t.Fatal("oversized create reached binding")
	}
	if _, err := lifecycleClient(t, h.Addr()).GetVolume(context.Background(), &control.GetLifecycleVolumeRequest{VolumeId: "too-large"}); status.Code(err) != codes.NotFound {
		t.Fatalf("oversized create left a record: %v", err)
	}
}
