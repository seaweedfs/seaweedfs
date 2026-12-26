package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// fakeFilerGRPC answers the real gRPC method paths with canned replies so the
// client's error mapping is tested against both SeaweedFS failure styles.
type fakeFilerGRPC struct {
	filerpb.UnimplementedSeaweedFilerServer

	mu         sync.Mutex
	createResp *filerpb.CreateEntryResponse
	createErr  error
	updateErr  error
	lookupResp *filerpb.LookupDirectoryEntryResponse
	lookupErr  error
	assignResp *filerpb.AssignVolumeResponse
	assignErr  error
	lookupVol  *filerpb.LookupVolumeResponse
	volLookups int // LookupVolume calls

	lastCreate *filerpb.CreateEntryRequest
	lastUpdate *filerpb.UpdateEntryRequest
	lastAssign *filerpb.AssignVolumeRequest
}

func (f *fakeFilerGRPC) CreateEntry(_ context.Context, r *filerpb.CreateEntryRequest) (*filerpb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastCreate = r
	if f.createErr != nil {
		return nil, f.createErr
	}
	if f.createResp != nil {
		return f.createResp, nil
	}
	return &filerpb.CreateEntryResponse{}, nil
}

func (f *fakeFilerGRPC) UpdateEntry(_ context.Context, r *filerpb.UpdateEntryRequest) (*filerpb.UpdateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastUpdate = r
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	return &filerpb.UpdateEntryResponse{}, nil
}

func (f *fakeFilerGRPC) LookupDirectoryEntry(_ context.Context, r *filerpb.LookupDirectoryEntryRequest) (*filerpb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lookupErr != nil {
		return nil, f.lookupErr
	}
	return f.lookupResp, nil
}

func (f *fakeFilerGRPC) AssignVolume(_ context.Context, r *filerpb.AssignVolumeRequest) (*filerpb.AssignVolumeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastAssign = r
	if f.assignErr != nil {
		return nil, f.assignErr
	}
	return f.assignResp, nil
}

func (f *fakeFilerGRPC) LookupVolume(_ context.Context, r *filerpb.LookupVolumeRequest) (*filerpb.LookupVolumeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.volLookups++
	return f.lookupVol, nil
}

func startFakeFiler(t *testing.T, f *fakeFilerGRPC) *SWFS {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	filerpb.RegisterSeaweedFilerServer(srv, f)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	c, err := DialSWFS(SWFSConfig{FilerGRPC: lis.Addr().String(), Collection: "swblock", Replication: "000", AssignPath: "/swblock/vols/v1"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestSWFS_CreateEntry_ErrorCodeStyle(t *testing.T) {
	f := &fakeFilerGRPC{}
	c := startFakeFiler(t, f)
	ctx := context.Background()

	// CreateEntry reports o_excl loss in ErrorCode with a nil gRPC error
	// (seaweed-mono server/filer_grpc_server.go CreateEntry).
	f.createResp = &filerpb.CreateEntryResponse{Error: "exists", ErrorCode: filerpb.FilerError_ENTRY_ALREADY_EXISTS}
	err := c.CreateEntry(ctx, "/d", &filerpb.Entry{Name: "x"}, true)
	if !errors.Is(err, ErrExists) {
		t.Fatalf("ENTRY_ALREADY_EXISTS: got %v want ErrExists", err)
	}
	if !f.lastCreate.OExcl {
		t.Fatalf("o_excl not sent")
	}

	f.createResp = &filerpb.CreateEntryResponse{Error: "precondition failed", ErrorCode: filerpb.FilerError_PRECONDITION_FAILED}
	if err := c.CreateEntry(ctx, "/d", &filerpb.Entry{Name: "x"}, true); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("PRECONDITION_FAILED: got %v want ErrPrecondition", err)
	}

	// Any other non-empty Error is still a failure, never silent success.
	f.createResp = &filerpb.CreateEntryResponse{Error: "parent is a file", ErrorCode: filerpb.FilerError_PARENT_IS_FILE}
	if err := c.CreateEntry(ctx, "/d", &filerpb.Entry{Name: "x"}, true); err == nil {
		t.Fatalf("PARENT_IS_FILE: got nil error")
	}

	f.createResp = &filerpb.CreateEntryResponse{}
	if err := c.CreateEntry(ctx, "/d", &filerpb.Entry{Name: "x"}, true); err != nil {
		t.Fatalf("ok create: %v", err)
	}
}

func TestSWFS_UpdateEntry_FailedPreconditionStyle(t *testing.T) {
	f := &fakeFilerGRPC{}
	c := startFakeFiler(t, f)
	ctx := context.Background()
	exp := map[string][]byte{"swb.gen": []byte("3"), "swb.epoch": []byte("1")}

	f.updateErr = status.Error(codes.FailedPrecondition, `extended attribute "swb.gen" changed`)
	if err := c.UpdateEntry(ctx, "/d", &filerpb.Entry{Name: "x"}, exp); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("FailedPrecondition: got %v want ErrPrecondition", err)
	}
	if string(f.lastUpdate.ExpectedExtended["swb.gen"]) != "3" || string(f.lastUpdate.ExpectedExtended["swb.epoch"]) != "1" {
		t.Fatalf("expected_extended not sent: %v", f.lastUpdate.ExpectedExtended)
	}

	f.updateErr = status.Error(codes.NotFound, "not found /d/x")
	if err := c.UpdateEntry(ctx, "/d", &filerpb.Entry{Name: "x"}, exp); !errors.Is(err, ErrNotFound) {
		t.Fatalf("NotFound: got %v want ErrNotFound", err)
	}

	f.updateErr = status.Error(codes.Unavailable, "down")
	err := c.UpdateEntry(ctx, "/d", &filerpb.Entry{Name: "x"}, exp)
	if err == nil || errors.Is(err, ErrPrecondition) || errors.Is(err, ErrNotFound) {
		t.Fatalf("Unavailable: got %v, want a plain (ambiguous) error", err)
	}

	f.updateErr = nil
	if err := c.UpdateEntry(ctx, "/d", &filerpb.Entry{Name: "x"}, exp); err != nil {
		t.Fatalf("ok update: %v", err)
	}
}

func TestSWFS_LookupEntry_NotFoundStyles(t *testing.T) {
	f := &fakeFilerGRPC{}
	c := startFakeFiler(t, f)
	ctx := context.Background()

	// The filer returns its raw sentinel, which crosses gRPC as Unknown.
	f.lookupErr = errors.New("filer: no entry is found in filer store")
	if _, err := c.LookupEntry(ctx, "/d", "x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Unknown+sentinel: got %v want ErrNotFound", err)
	}
	f.lookupErr = status.Error(codes.NotFound, "nope")
	if _, err := c.LookupEntry(ctx, "/d", "x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("NotFound: got %v want ErrNotFound", err)
	}
	f.lookupErr = nil
	f.lookupResp = &filerpb.LookupDirectoryEntryResponse{Entry: &filerpb.Entry{Name: "x", Content: []byte("m")}}
	e, err := c.LookupEntry(ctx, "/d", "x")
	if err != nil || string(e.Content) != "m" {
		t.Fatalf("found: %v %v", e, err)
	}
}

func TestSWFS_PutGet_RawUncompressedUpload(t *testing.T) {
	var (
		mu     sync.Mutex
		stored = map[string][]byte{}
		gotReq *http.Request
	)
	vol := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fid := strings.TrimPrefix(r.URL.Path, "/")
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodPost:
			gotReq = r.Clone(context.Background())
			b, _ := io.ReadAll(r.Body)
			stored[fid] = b
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"size":` + "1" + `}`))
		case http.MethodGet:
			b, ok := stored[fid]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = w.Write(b)
		}
	}))
	defer vol.Close()
	host := strings.TrimPrefix(vol.URL, "http://")

	f := &fakeFilerGRPC{
		assignResp: &filerpb.AssignVolumeResponse{FileId: "7,01abcdef", Auth: "tok", Fsync: true, Location: &filerpb.Location{Url: host}},
		lookupVol:  &filerpb.LookupVolumeResponse{LocationsMap: map[string]*filerpb.Locations{"7": {Locations: []*filerpb.Location{{Url: host}}}}},
	}
	c := startFakeFiler(t, f)
	ctx := context.Background()
	// Text-looking data: must still go up raw (no gzip, no type sniffing).
	data := bytes.Repeat([]byte("hello world\n"), 1000)
	fid, err := c.Put(ctx, data)
	if err != nil {
		t.Fatal(err)
	}
	if fid != "7,01abcdef" {
		t.Fatalf("fid %q", fid)
	}
	if f.lastAssign.Collection != "swblock" || f.lastAssign.Path != "/swblock/vols/v1" || f.lastAssign.Count != 1 {
		t.Fatalf("assign request %+v", f.lastAssign)
	}
	mu.Lock()
	r := gotReq
	mu.Unlock()
	if r.URL.Query().Get("fsync") != "true" {
		t.Fatalf("fsync not carried onto upload: %s", r.URL.RawQuery)
	}
	if ct := r.Header.Get("Content-Type"); ct != "application/octet-stream" {
		t.Fatalf("content-type %q", ct)
	}
	if ce := r.Header.Get("Content-Encoding"); ce != "" {
		t.Fatalf("content-encoding %q, want none", ce)
	}
	if a := r.Header.Get("Authorization"); a != "BEARER tok" {
		t.Fatalf("authorization %q", a)
	}
	got, err := c.Get(ctx, fid)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("get mismatch")
	}
	if _, err := c.Get(ctx, "7,0000dead"); err == nil {
		t.Fatalf("get of missing fid returned nil error")
	}
}

func TestSWFS_Put_AssignErrorIsFailure(t *testing.T) {
	f := &fakeFilerGRPC{assignResp: &filerpb.AssignVolumeResponse{Error: "no free volumes"}}
	c := startFakeFiler(t, f)
	if _, err := c.Put(context.Background(), []byte("x")); err == nil {
		t.Fatalf("assign error swallowed")
	}
}

// seaweedFullAnswer is SeaweedFS's assign answer once every volume is full
// and no volume slot is free (from a lab run on a store limited to -max 600).
const seaweedFullAnswer = `failed to find writable volumes for collection: replication:000 ttl: error: No writable volumes and no free volumes left for {"replication":{},"ttl":{"Count":0,"Unit":0}}`

// A full store is told apart from an unreachable one, in both answer styles
// (gRPC error and the response's error field) and on both assign paths
// (one object and a reserved range).
func TestSWFS_AssignOnAFullStoreIsRemoteFull(t *testing.T) {
	cases := []struct {
		name string
		f    *fakeFilerGRPC
		full bool
	}{
		{"rpc error", &fakeFilerGRPC{assignErr: status.Error(codes.Unknown, seaweedFullAnswer)}, true},
		{"response error", &fakeFilerGRPC{assignResp: &filerpb.AssignVolumeResponse{Error: seaweedFullAnswer}}, true},
		{"growth still running", &fakeFilerGRPC{assignErr: status.Error(codes.Unknown, "failed to find writable volumes for collection: replication:000 ttl: error: No writable volumes\ncontext deadline exceeded")}, false},
		{"unreachable", &fakeFilerGRPC{assignErr: status.Error(codes.Unavailable, "connection refused")}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := startFakeFiler(t, tc.f)
			_, err := c.Put(context.Background(), []byte("x"))
			if err == nil {
				t.Fatal("assign failure swallowed")
			}
			if got := errors.Is(err, storage.ErrChunkRemoteFull); got != tc.full {
				t.Fatalf("Put: full=%v, want %v: %v", got, tc.full, err)
			}
			_, err = c.reserve(context.Background(), 4, 1)
			if err == nil {
				t.Fatal("range assign failure swallowed")
			}
			if got := errors.Is(err, storage.ErrChunkRemoteFull); got != tc.full {
				t.Fatalf("reserve: full=%v, want %v: %v", got, tc.full, err)
			}
		})
	}
}

// The assign path handed to the client after the dial (SetAssignPath) is
// the path its object writes assign under: the filer's rules for that path
// (collection, replication, sync) govern them.
func TestSWFS_SetAssignPathIsTheAssignsPath(t *testing.T) {
	f := &fakeFilerGRPC{assignResp: &filerpb.AssignVolumeResponse{Error: "no free volumes"}}
	c := startFakeFiler(t, f)
	setter, ok := any(c).(interface{ SetAssignPath(string) })
	if !ok {
		t.Fatal("the store client takes no assign path after the dial")
	}
	setter.SetAssignPath("/chunks/of/the/volume")
	_, _ = c.Put(context.Background(), []byte("x"))
	f.mu.Lock()
	got := f.lastAssign
	f.mu.Unlock()
	if got == nil || got.GetPath() != "/chunks/of/the/volume" {
		t.Fatalf("the assign carried path %q; want the one handed to the client", got.GetPath())
	}
}

// storeSyncFixture is a store client over a fake filer whose assign answer
// the test flips, and a volume server that counts the uploads it receives.
func storeSyncFixture(t *testing.T) (*SWFS, *fakeFilerGRPC, func() int) {
	t.Helper()
	var mu sync.Mutex
	posts := 0
	vol := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			mu.Lock()
			posts++
			mu.Unlock()
			_, _ = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"size":1}`))
		}
	}))
	t.Cleanup(vol.Close)
	host := strings.TrimPrefix(vol.URL, "http://")
	f := &fakeFilerGRPC{assignResp: &filerpb.AssignVolumeResponse{FileId: "7,01abcdef", Fsync: true, Location: &filerpb.Location{Url: host}}}
	return startFakeFiler(t, f), f, func() int { mu.Lock(); defer mu.Unlock(); return posts }
}

func setFsync(f *fakeFilerGRPC, on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.assignResp = &filerpb.AssignVolumeResponse{FileId: f.assignResp.FileId, Fsync: on, Location: f.assignResp.Location}
}

// A client that REQUIRES the store's sync (a named
// volume's) refuses an upload whose assign answer does not fsync, read AT
// THAT WRITE (the rule changed after the client was made), before any byte
// is posted.
func TestSWFS_RequiredSyncRefusesAnUnsyncedUploadBeforeThePost(t *testing.T) {
	c, f, posts := storeSyncFixture(t)
	setter, ok := any(c).(interface{ SetRequireStoreSync(bool) })
	if !ok {
		t.Fatal("the store client cannot be told to require the store's sync")
	}
	setter.SetRequireStoreSync(true)
	c.SetAssignPath("/swblock/chunks")
	if _, err := c.Put(context.Background(), []byte("synced")); err != nil || posts() != 1 {
		t.Fatalf("an upload under a syncing rule: %v, %d post(s); want it posted", err, posts())
	}
	setFsync(f, false) // the rule changed after the client was made
	_, err := c.Put(context.Background(), []byte("not synced"))
	if err == nil || !strings.Contains(err.Error(), "store_not_synced") || !strings.Contains(err.Error(), "/swblock/chunks") || !strings.Contains(err.Error(), "fs.configure") {
		t.Fatalf("an upload under a rule that does not fsync: %v; want a store_not_synced refusal naming the path and the cure", err)
	}
	if posts() != 1 {
		t.Fatalf("the refused upload was posted (%d posts); want it refused BEFORE the post", posts())
	}
}

// A client that does not require it (a legacy volume's)
// uploads under a rule that does not fsync, as today.
func TestSWFS_UnrequiredSyncUploadsAsToday(t *testing.T) {
	c, f, posts := storeSyncFixture(t)
	setFsync(f, false)
	if _, err := c.Put(context.Background(), []byte("legacy")); err != nil || posts() != 1 {
		t.Fatalf("a legacy upload under a rule that does not fsync: %v, %d post(s); want it posted as today", err, posts())
	}
}
