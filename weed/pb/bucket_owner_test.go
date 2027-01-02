package pb

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
)

type namingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	address   ServerAddress
	signature int32
	server    *grpc.Server
	calls     atomic.Int32
	failing   atomic.Bool // streams end before their first answer
	changes   atomic.Int32
	refusal   atomic.Pointer[status.Status] // of changes, once made

	mu    sync.Mutex
	owner *namingFiler
	named int32 // signature given for owner
}

func (f *namingFiler) setOwner(owner *namingFiler, named int32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.owner, f.named = owner, named
}

func (f *namingFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Signature: f.signature}, nil
}

func (f *namingFiler) LookupDirectoryEntry(ctx context.Context, _ *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.calls.Add(1)
	f.mu.Lock()
	owner, named := f.owner, f.named
	f.mu.Unlock()
	if owner != nil {
		grpc.SetHeader(ctx, BucketOwnerHeader("/buckets/b", owner.address, named))
	}
	return &filer_pb.LookupDirectoryEntryResponse{LogSignature: f.signature}, nil
}

func (f *namingFiler) ListEntries(_ *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	f.calls.Add(1)
	if f.failing.Load() {
		return status.Error(codes.Unavailable, "going away")
	}
	return stream.Send(&filer_pb.ListEntriesResponse{SnapshotTsNs: int64(f.signature)})
}

func (f *namingFiler) change() error {
	f.changes.Add(1)
	return f.refusal.Load().Err()
}

func (f *namingFiler) LinkEntry(context.Context, *filer_pb.LinkEntryRequest) (*filer_pb.LinkEntryResponse, error) {
	return &filer_pb.LinkEntryResponse{}, f.change()
}

func (f *namingFiler) StreamRenameEntry(_ *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer) error {
	if err := f.change(); err != nil {
		return err
	}
	return stream.Send(&filer_pb.StreamRenameEntryResponse{})
}

func startNamingFiler(t *testing.T, signature int32) *namingFiler {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	f := &namingFiler{signature: signature, address: NewServerAddressWithGrpcPort("127.0.0.1:1", listener.Addr().(*net.TCPAddr).Port)}
	f.server = grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(f.server, f)
	go f.server.Serve(listener)
	t.Cleanup(f.server.Stop)
	return f
}

func lookupAt(at *namingFiler, dir, name string) (by int32, err error) {
	err = WithFilerClient(false, 0, at.address, grpc.WithTransportCredentials(insecure.NewCredentials()), func(client filer_pb.SeaweedFilerClient) error {
		resp, err := client.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		by = resp.GetLogSignature()
		return err
	})
	return by, err
}

func TestClientGoesToTheOwnerOnceItIsReached(t *testing.T) {
	owner, filer, wrong := startNamingFiler(t, 1), startNamingFiler(t, 2), startNamingFiler(t, 3)
	filer.setOwner(owner, owner.signature)
	wrong.setOwner(owner, 99) // the address means another filer to this client
	creds := grpc.WithTransportCredentials(insecure.NewCredentials())
	ctx := context.Background()
	lookup := func(at *namingFiler, dir, name string) int32 {
		by, err := lookupAt(at, dir, name)
		require.NoError(t, err)
		return by
	}
	require.Equal(t, filer.signature, lookup(filer, "/buckets/b", "f"))
	require.Eventually(t, func() bool { return lookup(filer, "/buckets/b", "f") == owner.signature }, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, filer.signature, lookup(filer, "/buckets/bb", "f"))
	require.Equal(t, filer.signature, lookup(filer, "/buckets", "c"))
	require.NoError(t, WithFilerClient(false, 0, filer.address, creds, func(client filer_pb.SeaweedFilerClient) error {
		for dir, want := range map[string]int32{"/buckets/b": owner.signature, "/buckets": filer.signature} {
			stream, err := client.ListEntries(ctx, &filer_pb.ListEntriesRequest{Directory: dir})
			require.NoError(t, err)
			resp, err := stream.Recv()
			require.NoError(t, err)
			require.Equal(t, int64(want), resp.SnapshotTsNs, dir)
		}
		return nil
	}))

	for range 20 {
		require.Equal(t, wrong.signature, lookup(wrong, "/buckets/b", "f"))
		time.Sleep(5 * time.Millisecond)
	}
}

func TestClientFollowsTheOwnerBackToItsFiler(t *testing.T) {
	a, b := startNamingFiler(t, 1), startNamingFiler(t, 2)
	lookup := func() int32 {
		by, err := lookupAt(a, "/buckets/b", "f")
		require.NoError(t, err)
		return by
	}
	a.setOwner(b, b.signature)
	require.Eventually(t, func() bool { return lookup() == b.signature }, 5*time.Second, 5*time.Millisecond)

	a.setOwner(nil, 0)
	b.setOwner(a, a.signature)
	require.Eventually(t, func() bool { return lookup() == a.signature }, 5*time.Second, 5*time.Millisecond)
	for range 20 {
		require.Equal(t, a.signature, lookup())
	}
}

func TestClientStaysWithTheFilerOnceTheOwnerIsOutOfReach(t *testing.T) {
	owner, filer := startNamingFiler(t, 1), startNamingFiler(t, 2)
	filer.setOwner(owner, owner.signature)
	require.Eventually(t, func() bool {
		by, err := lookupAt(filer, "/buckets/b", "f")
		return err == nil && by == owner.signature
	}, 5*time.Second, 5*time.Millisecond)

	owner.server.Stop()
	for range 20 {
		by, err := lookupAt(filer, "/buckets/b", "f")
		require.NoError(t, err)
		require.Equal(t, filer.signature, by)
	}
}

func TestClientListsAtTheFilerOnceTheOwnerIsOutOfReach(t *testing.T) {
	owner, filer := startNamingFiler(t, 1), startNamingFiler(t, 2)
	filer.setOwner(owner, owner.signature)
	list := func() (int64, error) {
		var by int64
		err := WithFilerClient(false, 0, filer.address, grpc.WithTransportCredentials(insecure.NewCredentials()), func(client filer_pb.SeaweedFilerClient) error {
			stream, err := client.ListEntries(context.Background(), &filer_pb.ListEntriesRequest{Directory: "/buckets/b"})
			if err != nil {
				return err
			}
			resp, err := stream.Recv()
			by = resp.GetSnapshotTsNs()
			return err
		})
		return by, err
	}
	require.Eventually(t, func() bool {
		lookupAt(filer, "/buckets/b", "f")
		by, err := list()
		return err == nil && by == int64(owner.signature)
	}, 5*time.Second, 5*time.Millisecond)

	owner.failing.Store(true)
	for range 20 {
		by, err := list()
		require.NoError(t, err)
		require.Equal(t, int64(filer.signature), by)
	}
}

// The owner may have made a change before its answer got lost. Only the caller
// can tell its own change from another client's.
func TestClientSendsAChangeAgainOnlyIfTheOwnerDidNotGetIt(t *testing.T) {
	refused, err := status.New(codes.Unavailable, filer_pb.NotWriteOwnerMessage+"/buckets/b").WithDetails(&errdetails.ErrorInfo{Reason: filer_pb.NotWriteOwnerReason})
	require.NoError(t, err)
	changes := map[string]func(client filer_pb.SeaweedFilerClient) error{
		"unary": func(client filer_pb.SeaweedFilerClient) error {
			_, err := client.LinkEntry(context.Background(), &filer_pb.LinkEntryRequest{OldDirectory: "/buckets/b", OldName: "f", NewDirectory: "/buckets/b", NewName: "g"})
			return err
		},
		"stream": func(client filer_pb.SeaweedFilerClient) error {
			stream, err := client.StreamRenameEntry(context.Background(), &filer_pb.StreamRenameEntryRequest{OldDirectory: "/buckets/b", OldName: "f", NewDirectory: "/buckets/b", NewName: "g"})
			if err == nil {
				_, err = stream.Recv()
			}
			return err
		},
	}
	for name, change := range changes {
		for _, tc := range []struct {
			name           string
			fail           func(owner *namingFiler)
			byOwner, again int32
		}{
			{"the answer is lost", func(owner *namingFiler) { owner.refusal.Store(status.New(codes.Unavailable, "going away")) }, 1, 0},
			{"it is not the owner", func(owner *namingFiler) { owner.refusal.Store(refused) }, 1, 1},
			{"it is down", func(owner *namingFiler) {
				owner.server.Stop()
				InvalidateGrpcConnection(owner.address.ToGrpcAddress()) // a call on it may count as sent
			}, 0, 1},
		} {
			t.Run(name+", "+tc.name, func(t *testing.T) {
				owner, filer := startNamingFiler(t, 1), startNamingFiler(t, 2)
				filer.setOwner(owner, owner.signature)
				require.Eventually(t, func() bool {
					by, err := lookupAt(filer, "/buckets/b", "f")
					return err == nil && by == owner.signature
				}, 5*time.Second, 5*time.Millisecond)
				tc.fail(owner)
				send := func() error {
					return WithFilerClient(false, 0, filer.address, grpc.WithTransportCredentials(insecure.NewCredentials()), change)
				}
				err := send()
				require.Equal(t, tc.again == 1, err == nil, "%v", err)
				require.Equal(t, tc.byOwner, owner.changes.Load())
				require.Equal(t, tc.again, filer.changes.Load())

				require.NoError(t, send(), "the next change goes to the filer")
				require.Equal(t, tc.byOwner, owner.changes.Load())
				require.Equal(t, tc.again+1, filer.changes.Load())
			})
		}
	}
}

func TestOwnerOutOfReachIsCheckedAgainOnlyAfterAnInterval(t *testing.T) {
	owner, filer := startNamingFiler(t, 1), startNamingFiler(t, 2)
	o := &bucketOwners{filer: filer.address.ToGrpcAddress(), opts: []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}}
	header := BucketOwnerHeader("/buckets/b", owner.address, owner.signature)
	known := func() bool {
		o.mu.RLock()
		defer o.mu.RUnlock()
		return o.owners["/buckets/b"] != ""
	}
	ctx := context.Background()
	o.learn(ctx, header)
	require.Eventually(t, known, 5*time.Second, 5*time.Millisecond)

	o.forget("/buckets/b", owner.address.ToGrpcAddress())
	o.learn(ctx, header)
	require.False(t, known())
}

// A token is signed for the filer that gets the call, also when that is not the
// one the client connected to.
func TestTokenIsSignedForTheFilerThatGetsTheCall(t *testing.T) {
	owner, filer := startNamingFiler(t, 1), startNamingFiler(t, 2)
	var signedFor []string
	ctx := security.WithPeerTokenSigner(context.Background(), func(address string) security.EncodedJwt {
		signedFor = append(signedFor, address)
		return "token"
	})
	creds := grpc.WithTransportCredentials(insecure.NewCredentials())
	require.NoError(t, WithFilerClient(false, 0, filer.address, creds, func(client filer_pb.SeaweedFilerClient) error {
		_, err := client.LookupDirectoryEntry(ctx, &filer_pb.LookupDirectoryEntryRequest{Directory: "/", Name: "f"})
		return err
	}))
	require.Equal(t, []string{filer.address.ToGrpcAddress()}, signedFor)
	filer.setOwner(owner, owner.signature)
	require.Eventually(t, func() bool {
		by, err := lookupAt(filer, "/buckets/b", "f")
		return err == nil && by == owner.signature
	}, 10*time.Second, 10*time.Millisecond)

	signedFor = nil
	require.NoError(t, WithFilerClient(false, 0, filer.address, creds, func(client filer_pb.SeaweedFilerClient) error {
		if _, err := client.LookupDirectoryEntry(ctx, &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/b", Name: "f"}); err != nil {
			return err
		}
		stream, err := client.ListEntries(ctx, &filer_pb.ListEntriesRequest{Directory: "/buckets/b"})
		if err == nil {
			_, err = stream.Recv()
		}
		return err
	}))
	require.Equal(t, []string{owner.address.ToGrpcAddress(), owner.address.ToGrpcAddress()}, signedFor)
}
