package mount

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
)

// tokenRecordingFiler records the authorization each lookup arrived with.
// onLookup, when set, decides the reply for each call by its 1-based number.
type tokenRecordingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu       sync.Mutex
	tokens   []string
	calls    atomic.Int32
	onLookup func(call int32) error
}

func (s *tokenRecordingFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	call := s.calls.Add(1)
	md, _ := metadata.FromIncomingContext(ctx)
	s.mu.Lock()
	s.tokens = append(s.tokens, joinAuthorization(md))
	s.mu.Unlock()
	if s.onLookup != nil {
		if err := s.onLookup(call); err != nil {
			return nil, err
		}
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name}}, nil
}

func (s *tokenRecordingFiler) seen() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.tokens...)
}

func joinAuthorization(md metadata.MD) string {
	values := md.Get("authorization")
	switch len(values) {
	case 0:
		return ""
	case 1:
		return values[0]
	}
	return "multiple"
}

func writeMountTokenFile(t *testing.T, path, token string) {
	t.Helper()
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

func lookupThroughMount(wfs *WFS) error {
	return wfs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		_, err := client.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/", Name: "x"})
		return err
	})
}

func newTokenTestWFS(t *testing.T, filer pb.ServerAddress, source security.FilerTokenSource) *WFS {
	t.Helper()
	wfs := newInvalidateTestWFS(t)
	wfs.option.FilerAddresses = []pb.ServerAddress{filer}
	wfs.option.FilerTokenSource = source
	atomic.StoreInt32(&wfs.option.filerIndex, 0)
	return wfs
}

// Without -filer.tokenFile the mount's calls carry no bearer, as before.
func TestMountFilerCallsWithoutTokenFileCarryNoAuthorization(t *testing.T) {
	fake := &tokenRecordingFiler{}
	wfs := newTokenTestWFS(t, listenFiler(t, fake), nil)
	if err := lookupThroughMount(wfs); err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if got := fake.seen(); len(got) != 1 || got[0] != "" {
		t.Fatalf("authorization = %q, want none", got)
	}
}

// Each call reads the file, so a replacement reaches the next call over the
// same cached channel.
func TestMountFilerCallsCarryCurrentTokenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	writeMountTokenFile(t, path, "token-one")
	fake := &tokenRecordingFiler{}
	wfs := newTokenTestWFS(t, listenFiler(t, fake), security.FilerTokenFile(path))

	if err := lookupThroughMount(wfs); err != nil {
		t.Fatalf("first lookup: %v", err)
	}
	writeMountTokenFile(t, path, "token-two")
	if err := lookupThroughMount(wfs); err != nil {
		t.Fatalf("second lookup: %v", err)
	}
	got := fake.seen()
	if len(got) != 2 || got[0] != "Bearer token-one" || got[1] != "Bearer token-two" {
		t.Fatalf("authorization = %q, want the token current at each call", got)
	}
}

// A retried attempt resolves the token again: the replacement written while
// the first attempt failed is what the retry presents.
func TestMountFilerRetryUsesReplacedToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	writeMountTokenFile(t, path, "token-old")
	fake := &tokenRecordingFiler{}
	fake.onLookup = func(call int32) error {
		if call == 1 {
			writeMountTokenFile(t, path, "token-new")
			return status.Error(codes.Unavailable, "filer restarting")
		}
		return nil
	}
	wfs := newTokenTestWFS(t, listenFiler(t, fake), security.FilerTokenFile(path))

	if err := lookupThroughMount(wfs); err != nil {
		t.Fatalf("lookup: %v", err)
	}
	got := fake.seen()
	if len(got) != 2 || got[0] != "Bearer token-old" || got[1] != "Bearer token-new" {
		t.Fatalf("authorization = %q, want the retry to carry the replaced token", got)
	}
}

// Two mounts of one filer share its cached channel but keep their own
// identities, in either order.
func TestTwoMountsKeepTheirOwnTokensOnASharedChannel(t *testing.T) {
	dir := t.TempDir()
	pathA, pathB := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	writeMountTokenFile(t, pathA, "token-a")
	writeMountTokenFile(t, pathB, "token-b")
	fake := &tokenRecordingFiler{}
	filer := listenFiler(t, fake)
	mountA := newTokenTestWFS(t, filer, security.FilerTokenFile(pathA))
	mountB := newTokenTestWFS(t, filer, security.FilerTokenFile(pathB))
	anonymous := newTokenTestWFS(t, filer, nil)

	for _, wfs := range []*WFS{anonymous, mountA, mountB, anonymous, mountB, mountA} {
		if err := lookupThroughMount(wfs); err != nil {
			t.Fatalf("lookup: %v", err)
		}
	}
	want := []string{"", "Bearer token-a", "Bearer token-b", "", "Bearer token-b", "Bearer token-a"}
	got := fake.seen()
	if len(got) != len(want) {
		t.Fatalf("authorization = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("authorization = %q, want %q", got, want)
		}
	}

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		for _, wfs := range []*WFS{mountA, mountB} {
			wg.Add(1)
			go func(wfs *WFS) {
				defer wg.Done()
				if err := lookupThroughMount(wfs); err != nil {
					t.Errorf("concurrent lookup: %v", err)
				}
			}(wfs)
		}
	}
	wg.Wait()
	counts := map[string]int{}
	for _, token := range fake.seen()[len(want):] {
		counts[token]++
	}
	if counts["Bearer token-a"] != 20 || counts["Bearer token-b"] != 20 || len(counts) != 2 {
		t.Fatalf("concurrent authorization counts = %v, want 20 of each mount's token", counts)
	}
}

// A configured file that cannot be read fails the call before it reaches the
// filer: never anonymously, never with another identity.
func TestMountFilerCallFailsLocallyWithoutTokenFile(t *testing.T) {
	fake := &tokenRecordingFiler{}
	missing := filepath.Join(t.TempDir(), "missing")
	wfs := newTokenTestWFS(t, listenFiler(t, fake), security.FilerTokenFile(missing))

	if err := lookupThroughMount(wfs); err == nil {
		t.Fatal("lookup succeeded without a readable token file")
	}
	if got := fake.calls.Load(); got != 0 {
		t.Fatalf("filer saw %d calls, want none", got)
	}
}

// sseConfigFiler answers the SSE-S3 reader's configuration call.
type sseConfigFiler struct {
	tokenRecordingFiler
	master string
}

func (s *sseConfigFiler) GetFilerConfiguration(ctx context.Context, req *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	s.mu.Lock()
	s.tokens = append(s.tokens, joinAuthorization(md))
	s.mu.Unlock()
	return &filer_pb.GetFilerConfigurationResponse{Masters: []string{s.master}}, nil
}

type recordingMaster struct {
	master_pb.UnimplementedSeaweedServer
	mu     sync.Mutex
	tokens []string
}

func (m *recordingMaster) ListClusterNodes(ctx context.Context, req *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	m.mu.Lock()
	m.tokens = append(m.tokens, joinAuthorization(md))
	m.mu.Unlock()
	return &master_pb.ListClusterNodesResponse{ClusterNodes: []*master_pb.ListClusterNodesResponse_ClusterNode{{S3Endpoint: "http://127.0.0.1:1"}}}, nil
}

// The SSE-S3 reader presents the token to the filer only; the master it then
// asks for gateways gets no filer credential.
func TestListS3EndpointsSendsTokenToFilerOnly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	writeMountTokenFile(t, path, "token-sse")

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	master := &recordingMaster{}
	server := grpc.NewServer()
	master_pb.RegisterSeaweedServer(server, master)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	masterAddr := pb.NewServerAddressWithGrpcPort("127.0.0.1:1", listener.Addr().(*net.TCPAddr).Port)

	filer := &sseConfigFiler{master: string(masterAddr)}
	endpoints, err := listS3Endpoints(context.Background(), []pb.ServerAddress{listenFiler(t, filer)},
		grpc.WithTransportCredentials(insecure.NewCredentials()), security.FilerTokenFile(path))
	if err != nil || len(endpoints) != 1 {
		t.Fatalf("listS3Endpoints = %v, %v", endpoints, err)
	}
	if got := filer.seen(); len(got) != 1 || got[0] != "Bearer token-sse" {
		t.Fatalf("filer authorization = %q, want the mount token", got)
	}
	master.mu.Lock()
	defer master.mu.Unlock()
	if len(master.tokens) != 1 || master.tokens[0] != "" {
		t.Fatalf("master authorization = %q, want none", master.tokens)
	}
}
