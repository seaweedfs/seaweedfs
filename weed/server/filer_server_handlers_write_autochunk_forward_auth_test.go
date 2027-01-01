package weed_server

import (
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// HTTP append and offset forwarding must keep compatibility-mode requests
// tokenless while require-mode carries the request's bearer to the owner.
func TestSaveMetaDataHTTPForwardAuthFollowsRequireMode(t *testing.T) {
	for _, tc := range []struct {
		name         string
		requireToken bool
		write        string
		auth         string
		wantError    codes.Code
	}{
		{name: "compatibility/append expired bearer", write: "append", auth: "expired", wantError: codes.OK},
		{name: "compatibility/append unrelated bearer", write: "append", auth: "unrelated", wantError: codes.OK},
		{name: "compatibility/append AT cookie", write: "append", auth: "cookie", wantError: codes.OK},
		{name: "compatibility/offset expired bearer", write: "offset", auth: "expired", wantError: codes.OK},
		{name: "require/append valid bearer", requireToken: true, write: "append", auth: "valid", wantError: codes.OK},
		{name: "require/append expired bearer", requireToken: true, write: "append", auth: "expired", wantError: codes.Unauthenticated},
		{name: "require/append unrelated bearer", requireToken: true, write: "append", auth: "unrelated", wantError: codes.Unauthenticated},
		{name: "require/append valid AT cookie", requireToken: true, write: "append", auth: "cookie", wantError: codes.OK},
		{name: "require/offset valid bearer", requireToken: true, write: "offset", auth: "valid", wantError: codes.OK},
		{name: "require/offset expired bearer", requireToken: true, write: "offset", auth: "expired", wantError: codes.Unauthenticated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, key := newHTTPForwardAuthFilers(t, tc.requireToken)
			path := c.keyOwnedBy(t, c.addrB, c.addrB)
			seedHTTPForwardEntry(t, c, path, tc.write)
			requestURL := string(path)
			if tc.write == "append" {
				requestURL += "?op=append"
			}
			r := httptest.NewRequest(http.MethodPut, requestURL, nil)
			setHTTPForwardAuth(t, r, key, tc.auth)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var saveErr error
			var uncommitted []*filer_pb.FileChunk
			if tc.write == "append" {
				_, saveErr, uncommitted = c.fsA.saveMetaData(ctx, r, path.Name(), "", &operation.StorageOption{}, 4, nil, nil, 3, []byte("new"))
			} else {
				_, saveErr, uncommitted = c.fsA.saveMetaData(ctx, r, path.Name(), "", &operation.StorageOption{}, 4, nil, []*filer_pb.FileChunk{{FileId: "3,new", Offset: 3, Size: 3}}, 6, nil)
			}
			if got := status.Code(saveErr); got != tc.wantError {
				t.Fatalf("saveMetaData error code = %v, want %v (error=%v)", got, tc.wantError, saveErr)
			}
			if tc.write == "offset" && tc.wantError != codes.OK {
				if len(uncommitted) != 1 || uncommitted[0].GetFileIdString() != "3,new" {
					t.Fatalf("refused offset write uncommitted chunks = %v, want only the new chunk", uncommitted)
				}
			} else if len(uncommitted) != 0 {
				t.Fatalf("uncommitted chunks = %v, want none", uncommitted)
			}

			stored, err := c.store.FindEntry(ctx, path)
			if err != nil {
				t.Fatalf("find entry: %v", err)
			}
			if tc.write == "append" {
				wantContent := ""
				if tc.wantError == codes.OK {
					wantContent = "new"
				}
				if got := string(stored.Content); got != wantContent {
					t.Fatalf("stored content = %q, want %q", got, wantContent)
				}
			} else {
				wantChunks := 1
				wantSize := uint64(3)
				if tc.wantError == codes.OK {
					wantChunks = 2
					wantSize = 6
				}
				if got := len(stored.GetChunks()); got != wantChunks {
					t.Fatalf("stored chunk count = %d, want %d", got, wantChunks)
				}
				if got := stored.FileSize; got != wantSize {
					t.Fatalf("stored file size = %d, want %d", got, wantSize)
				}
			}
		})
	}
}

// A refused append deletes the manifest this filer generated, but not the
// committed chunks the manifest lists.
func TestRefusedHTTPAppendCleansGeneratedManifest(t *testing.T) {
	c, key := newHTTPForwardAuthFilers(t, true)
	_, uploaded := newInlineAppendUploadServer(t, c.fsA.filer, 0, 0)
	path := c.keyOwnedBy(t, c.addrB, c.addrB)
	entry := newFileEntry(string(path), 7)
	for i := 0; i < filer.SmallChunkManifestBatch-1; i++ {
		entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{FileId: fmt.Sprintf("3,old%d", i), Offset: int64(i) * 3, Size: 3})
	}
	entry.FileSize = uint64(len(entry.Chunks)) * 3
	if err := c.store.InsertEntry(context.Background(), entry); err != nil {
		t.Fatalf("seed entry: %v", err)
	}
	r := httptest.NewRequest(http.MethodPut, string(path)+"?op=append", nil)
	setHTTPForwardAuth(t, r, key, "expired")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, saveErr, uncommitted := c.fsA.saveMetaData(ctx, r, path.Name(), "", &operation.StorageOption{}, 4, nil, []*filer_pb.FileChunk{{FileId: "3,new", Size: 3}}, 3, nil)
	if got := status.Code(saveErr); got != codes.Unauthenticated {
		t.Fatalf("saveMetaData error code = %v, want Unauthenticated (error=%v)", got, saveErr)
	}
	if len(uncommitted) != 1 || uncommitted[0].GetFileIdString() != "3,new" {
		t.Fatalf("uncommitted chunks = %v, want only the new chunk", uncommitted)
	}

	uploaded.mu.Lock()
	var manifests []string
	for fileId := range uploaded.data {
		manifests = append(manifests, fileId)
	}
	uploaded.mu.Unlock()
	if len(manifests) != 1 {
		t.Fatalf("uploaded blobs = %v, want one generated manifest", manifests)
	}
	var queued []string
	c.fsA.filer.FileIdDeletionQueue.Consume(func(fileIds []string) { queued = append(queued, fileIds...) })
	if len(queued) != 1 || queued[0] != manifests[0] {
		t.Fatalf("queued deletions = %v, want only the generated manifest %s", queued, manifests[0])
	}

	stored, err := c.store.FindEntry(ctx, path)
	if err != nil {
		t.Fatalf("find entry: %v", err)
	}
	if got := len(stored.GetChunks()); got != filer.SmallChunkManifestBatch-1 {
		t.Fatalf("stored chunk count = %d, want %d", got, filer.SmallChunkManifestBatch-1)
	}
}

// A write that waits for an owner whose host is gone is refused once the ring
// names this filer. It was never sent, so its chunks are given back to delete.
func TestUnsentHTTPWriteGivesItsChunksBack(t *testing.T) {
	c, _ := newHTTPForwardAuthFilers(t, false)
	gone := newGoneFiler(t)
	path := c.pathOfGone(t, gone)
	// This filer grants the lock on the path itself: only the forward waits.
	ring := c.fsA.filer.Dlm.LockRing
	for i := 0; ring.WriteOwner(entryRouteKey(path)) != gone.addr || ring.GetPrimary(string(path)) != c.addrA; i++ {
		path = util.FullPath(fmt.Sprintf("/unsent-%d", i))
	}
	seedHTTPForwardEntry(t, c, path, "offset")
	r := httptest.NewRequest(http.MethodPut, string(path), nil)

	var uncommitted []*filer_pb.FileChunk
	saveErr := c.callWhileOwnerIsGone(t, gone, []pb.ServerAddress{c.addrA}, nil, func() (err error) {
		_, err, uncommitted = c.fsA.saveMetaData(context.Background(), r, path.Name(), "", &operation.StorageOption{}, 4, nil, []*filer_pb.FileChunk{{FileId: "3,new", Offset: 3, Size: 3}}, 6, nil)
		return err
	})
	if !filer_pb.IsNotWriteOwner(saveErr) {
		t.Fatalf("saveMetaData error = %v, want the write refused", saveErr)
	}
	if len(uncommitted) != 1 || uncommitted[0].GetFileIdString() != "3,new" {
		t.Fatalf("uncommitted chunks = %v, want only the new chunk", uncommitted)
	}
}

// committingFiler answers for a filer that stores a create and loses the reply,
// or, without a store, for one that refuses it and names the bucket's owner.
type committingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	addr    pb.ServerAddress
	store   *renameTestStore
	owner   *committingFiler
	creates atomic.Int32
}

func startCommittingFiler(t *testing.T, store *renameTestStore, owner *committingFiler) *committingFiler {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	f := &committingFiler{addr: pb.NewServerAddressWithGrpcPort(lis.Addr().String(), lis.Addr().(*net.TCPAddr).Port), store: store, owner: owner}
	pb.InvalidateGrpcConnection(f.addr.ToGrpcAddress())
	srv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(srv, f)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		pb.InvalidateGrpcConnection(f.addr.ToGrpcAddress())
	})
	return f
}

func (f *committingFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Signature: 7}, nil
}

func (f *committingFiler) LookupDirectoryEntry(ctx context.Context, _ *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if f.owner != nil {
		grpc.SetHeader(ctx, pb.BucketOwnerHeader("/buckets/b", f.owner.addr, 7))
		return &filer_pb.LookupDirectoryEntryResponse{}, nil
	}
	return &filer_pb.LookupDirectoryEntryResponse{LogSignature: 7}, nil
}

func (f *committingFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.creates.Add(1)
	entry := filer.FromPbEntry(req.Directory, req.Entry)
	if f.store == nil {
		return nil, notWriteOwnerError(entryRouteKey(entry.FullPath), "other:1")
	}
	if err := f.store.InsertEntry(ctx, entry); err != nil {
		return nil, err
	}
	return nil, status.Error(codes.Unavailable, "the reply is lost")
}

// A client that knows the bucket's owner sends the write there. If the reply is
// lost, the write may be stored: it is not sent to the ring's owner as well.
func TestHTTPWriteWithoutAReplyKeepsItsChunks(t *testing.T) {
	slack := notWriteOwnerRetrySlack
	notWriteOwnerRetrySlack = 200 * time.Millisecond
	t.Cleanup(func() { notWriteOwnerRetrySlack = slack })

	c, _ := newHTTPForwardAuthFilers(t, false)
	bucketOwner := startCommittingFiler(t, c.store, nil)
	ringOwner := startCommittingFiler(t, nil, bucketOwner)
	setRing(c.fsA, 0, []pb.ServerAddress{c.addrA, ringOwner.addr})
	ring := c.fsA.filer.Dlm.LockRing
	var path util.FullPath
	for i := 0; path == "" || ring.WriteOwner(entryRouteKey(path)) != ringOwner.addr || ring.GetPrimary(string(path)) != c.addrA; i++ {
		path = util.FullPath(fmt.Sprintf("/buckets/b/f%d", i))
	}
	seedHTTPForwardEntry(t, c, path, "offset")

	dir, name := path.DirAndName()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		var by int32
		if err := pb.WithGrpcClient(context.Background(), false, 0, func(conn *grpc.ClientConn) error {
			resp, err := filer_pb.NewSeaweedFilerClient(conn).LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
			by = resp.GetLogSignature()
			return err
		}, ringOwner.addr.ToGrpcAddress(), false, c.dial); err != nil {
			t.Fatalf("lookup: %v", err)
		}
		if by == 7 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the connection did not learn the owner of the bucket")
		}
	}

	r := httptest.NewRequest(http.MethodPut, string(path), nil)
	_, saveErr, uncommitted := c.fsA.saveMetaData(context.Background(), r, path.Name(), "", &operation.StorageOption{}, 4, nil, []*filer_pb.FileChunk{{FileId: "3,new", Offset: 3, Size: 3}}, 6, nil)
	if status.Code(saveErr) != codes.Unavailable || filer_pb.IsNotWriteOwner(saveErr) {
		t.Fatalf("saveMetaData error = %v, want the lost reply", saveErr)
	}
	if bucketOwner.creates.Load() != 1 || ringOwner.creates.Load() != 0 {
		t.Fatalf("creates = %d at the bucket's owner and %d at the ring's, want one and none", bucketOwner.creates.Load(), ringOwner.creates.Load())
	}
	stored, err := c.store.FindEntry(context.Background(), path)
	if err != nil || len(stored.GetChunks()) != 2 {
		t.Fatalf("stored entry = %v, %v, want both chunks", stored, err)
	}
	if len(uncommitted) != 0 {
		t.Fatalf("uncommitted chunks = %v, which the stored entry has", uncommitted)
	}
}

func newHTTPForwardAuthFilers(t *testing.T, requireToken bool) (*twoFilers, security.SigningKey) {
	t.Helper()
	keyBytes := make([]byte, 32)
	if _, err := rand.Read(keyBytes); err != nil {
		t.Fatalf("generate filer signing key: %v", err)
	}
	key := security.SigningKey(keyBytes)
	c := newTwoFilers(t, func(fs *FilerServer) {
		fs.option.SaveToFilerLimit = 64
		fs.filerGuard = security.NewGuard(nil, string(key), 10, "", 0, "", "")
		fs.filer.PeerContext = fs.peerContext
		fs.grpcScopeSettings.Store(&grpcScopeSettings{requireToken: requireToken})
		fs.grpcScope = newFilerGrpcScope(scopeConfig{
			signingKey:       fs.filerGuard.SigningKey,
			verificationKeys: func() (security.SigningKey, security.SigningKey) { return fs.filerGuard.VerificationKeys(true) },
			requireToken:     func() bool { return requireToken },
		}, fs)
	})
	sharedWriteRing(c)
	return c, key
}

func seedHTTPForwardEntry(t *testing.T, c *twoFilers, path util.FullPath, write string) {
	t.Helper()
	if write == "append" {
		c.seed(t, path)
		return
	}
	entry := newFileEntry(string(path), 7)
	entry.FileSize = 3
	entry.Chunks = []*filer_pb.FileChunk{{FileId: "3,old", Offset: 0, Size: 3}}
	if err := c.store.InsertEntry(context.Background(), entry); err != nil {
		t.Fatalf("seed offset entry: %v", err)
	}
}

func setHTTPForwardAuth(t *testing.T, r *http.Request, key security.SigningKey, kind string) {
	t.Helper()
	switch kind {
	case "valid":
		r.Header.Set("Authorization", "Bearer "+peerAdminToken(key))
	case "expired":
		claims := jwt.RegisteredClaims{ExpiresAt: jwt.NewNumericDate(time.Now().Add(-time.Minute))}
		token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(key))
		if err != nil {
			t.Fatalf("sign expired test token: %v", err)
		}
		r.Header.Set("Authorization", "Bearer "+token)
	case "unrelated":
		r.Header.Set("Authorization", "Bearer "+peerAdminToken(security.SigningKey("unrelated-key")))
	case "cookie":
		r.AddCookie(&http.Cookie{Name: "AT", Value: peerAdminToken(key)})
	default:
		t.Fatalf("unknown HTTP auth kind %q", kind)
	}
}
