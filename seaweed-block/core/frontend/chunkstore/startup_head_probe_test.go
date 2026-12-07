package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net"
	"path"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type conditionalProbeServer struct {
	configFiler
	store   *fakeFiler
	mode    string
	updates int // updates without a write condition: the wrong-generation exchange
	// chunkProbes counts updates carrying a write condition: the chunk
	// condition probe. Only mode conditional-chunk-filer enforces it; the
	// other modes drop it, as a filer that predates it does.
	chunkProbes          int
	headReadsAfterUpdate int
	creates              []*filerpb.CreateEntryRequest
}

func (f *conditionalProbeServer) CreateEntry(ctx context.Context, r *filerpb.CreateEntryRequest) (*filerpb.CreateEntryResponse, error) {
	if f.mode == "create-deadline" {
		return nil, status.Error(codes.DeadlineExceeded, "probe waited behind assign retries")
	}
	f.mu.Lock()
	f.creates = append(f.creates, r)
	f.mu.Unlock()
	if err := f.store.CreateEntry(ctx, r.Directory, r.Entry, r.OExcl); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &filerpb.CreateEntryResponse{}, nil
}
func (f *conditionalProbeServer) UpdateEntry(ctx context.Context, r *filerpb.UpdateEntryRequest) (*filerpb.UpdateEntryResponse, error) {
	f.mu.Lock()
	if r.GetCondition() != nil {
		f.chunkProbes++
	} else {
		f.updates++
	}
	mode := f.mode
	f.mu.Unlock()
	if r.GetCondition() != nil {
		// The HEAD gate passed; only the chunk condition probe fails here.
		switch mode {
		case "chunk-probe-unavailable":
			return nil, status.Error(codes.Unavailable, "lost answer")
		case "chunk-probe-deadline":
			return nil, status.Error(codes.DeadlineExceeded, "no answer in time")
		case "chunk-probe-internal":
			return nil, status.Error(codes.Internal, "filer error")
		case "chunk-probe-not-found":
			return nil, status.Error(codes.NotFound, "update target absent")
		}
	}
	if mode == "conditional-chunk-filer" && r.GetCondition() != nil {
		var fids []string
		for _, c := range r.GetCondition().GetClauses() {
			if c.GetKind() != filerpb.WriteCondition_IF_CHUNKS_EQUAL {
				return nil, status.Error(codes.InvalidArgument, "unexpected clause")
			}
			fids = append(fids, c.GetFids()...)
		}
		if err := f.store.UpdateEntryIfChunks(ctx, r.Directory, r.Entry, r.ExpectedExtended, fids); err != nil {
			if errors.Is(err, ErrPrecondition) {
				return nil, status.Error(codes.FailedPrecondition, err.Error())
			}
			return nil, status.Error(codes.Internal, err.Error())
		}
		return &filerpb.UpdateEntryResponse{}, nil
	}
	if mode == "not-found" {
		return nil, status.Error(codes.NotFound, "update target absent")
	}
	if mode == "transport-error" {
		return nil, status.Error(codes.Unavailable, "lost answer")
	}
	expected := r.ExpectedExtended
	if mode == "ignores-conditions" || mode == "mutates-then-refuses" {
		expected = nil
	}
	if err := f.store.UpdateEntry(ctx, r.Directory, r.Entry, expected); err != nil {
		if errors.Is(err, ErrPrecondition) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		return nil, status.Error(codes.Internal, err.Error())
	}
	if mode == "mutates-then-refuses" {
		return nil, status.Error(codes.FailedPrecondition, "refused after mutation")
	}

	return &filerpb.UpdateEntryResponse{}, nil
}
func (f *conditionalProbeServer) LookupDirectoryEntry(ctx context.Context, r *filerpb.LookupDirectoryEntryRequest) (*filerpb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	if r.Name == layout.HeadName && f.updates > 0 {
		f.headReadsAfterUpdate++
	}
	failProbeRead := f.mode == "chunk-probe-lookup-error" && f.headReadsAfterUpdate == 2
	f.mu.Unlock()
	// After the wrong-generation exchange the gate confirms HEAD (first read);
	// the second read is the chunk condition probe's.
	if failProbeRead {
		return nil, status.Error(codes.Unavailable, "lookup lost")
	}
	e, err := f.store.LookupEntry(ctx, r.Directory, r.Name)
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	return &filerpb.LookupDirectoryEntryResponse{Entry: e}, nil
}
func (f *conditionalProbeServer) ListEntries(r *filerpb.ListEntriesRequest, stream grpc.ServerStreamingServer[filerpb.ListEntriesResponse]) error {
	entries, err := f.store.ListEntries(stream.Context(), r.Directory, r.Prefix, r.StartFromFileName, r.Limit)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := stream.Send(&filerpb.ListEntriesResponse{Entry: e}); err != nil {
			return err
		}
	}
	return nil
}
func (f *conditionalProbeServer) DeleteEntry(ctx context.Context, r *filerpb.DeleteEntryRequest) (*filerpb.DeleteEntryResponse, error) {
	if (f.mode == "cleanup-head-error" && r.Name == "HEAD") || (f.mode == "cleanup-dir-error" && strings.HasPrefix(r.Name, ".startup-head-probe-")) {
		return nil, status.Error(codes.Unavailable, "injected cleanup failure")
	}
	if r.IsRecursive {
		return nil, status.Error(codes.InvalidArgument, "recursive probe cleanup")
	}
	if err := f.store.DeleteEntry(ctx, r.Directory, r.Name, r.ExpectedExtended); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &filerpb.DeleteEntryResponse{}, nil
}
func TestCatalogStartupRequiresWrongGenerationHeadRefusal(t *testing.T) {
	for _, mode := range []string{"ignores-conditions", "mutates-then-refuses", "transport-error", "not-found", "conditional-filer", "conditional-chunk-filer", "cleanup-head-error", "cleanup-dir-error",
		// The HEAD gate passes; the chunk condition probe gets no definite refusal.
		"chunk-probe-unavailable", "chunk-probe-deadline", "chunk-probe-internal", "chunk-probe-not-found", "chunk-probe-lookup-error"} {
		t.Run(mode, func(t *testing.T) {
			var logs bytes.Buffer
			previous := log.Writer()
			log.SetOutput(&logs)
			defer log.SetOutput(previous)
			srv := grpc.NewServer()
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			f := &conditionalProbeServer{store: newFakeFiler(), mode: mode}
			filerpb.RegisterSeaweedFilerServer(srv, f)
			go func() { _ = srv.Serve(lis) }()
			t.Cleanup(srv.Stop)
			_, port, _ := net.SplitHostPort(lis.Addr().String())
			f.masters = []string{startMaster(t, &nodesMaster{filers: []string{"127.0.0.1:8888." + port}})}
			// Preserve an unrelated namespace entry across the complete startup probe.
			putFile(t, f.store, "/blocks/existing/keep", []byte("untouched"))
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			cat, client, err := DialBCatalog(ctx, SWFSConfig{FilerGRPC: lis.Addr().String(), AssignPath: "/blocks"})
			if client != nil {
				defer client.Close()
			}
			admitted := mode == "conditional-filer" || mode == "conditional-chunk-filer" || strings.HasPrefix(mode, "cleanup-") || strings.HasPrefix(mode, "chunk-probe-")
			if !admitted {
				if !errors.Is(err, ErrConditionalHead) || cat != nil || !strings.Contains(err.Error(), "conditional HEAD") {
					t.Fatalf("broken conditional startup: cat=%v err=%v", cat, err)
				}
			} else if err != nil || cat == nil {
				t.Fatalf("conditional startup: %v", err)
			}
			if strings.HasPrefix(mode, "cleanup-") && (!strings.Contains(logs.String(), "leftover=") || !strings.Contains(logs.String(), "injected cleanup failure")) {
				t.Fatalf("cleanup warning missing: %s", logs.String())
			}
			f.mu.Lock()
			updates, chunkProbes := f.updates, f.chunkProbes
			creates := append([]*filerpb.CreateEntryRequest(nil), f.creates...)
			f.mu.Unlock()
			// An admitted startup sends one chunk condition probe, over the
			// real client, and keeps the guard on only if the filer refused it.
			wantProbes, wantGuard := 0, ""
			if admitted {
				wantProbes, wantGuard = 1, MetadataGuardReread
				if mode == "chunk-probe-lookup-error" {
					wantProbes = 0 // the probe could not read HEAD, so it sent nothing
				}
				if mode == "conditional-chunk-filer" {
					wantGuard = MetadataGuardChunks
				}
			}
			if chunkProbes != wantProbes {
				t.Fatalf("chunk condition probes=%d want %d", chunkProbes, wantProbes)
			}
			if admitted && cat.MetadataGuard() != wantGuard {
				t.Fatalf("metadata guard %q want %q", cat.MetadataGuard(), wantGuard)
			}
			if admitted && !strings.Contains(logs.String(), "metadata change guard: "+wantGuard) {
				t.Fatalf("the startup log does not name the guard %q: %s", wantGuard, logs.String())
			}
			if admitted {
				st, err := cat.Store(VolumeRef{Name: "v1", ID: layout.VolumeID{1}})
				if err != nil || st.ChunkGuard() != (wantGuard == MetadataGuardChunks) {
					t.Fatalf("a store the catalog opens has chunk guard %v (%v), want %v", st.ChunkGuard(), err, wantGuard == MetadataGuardChunks)
				}
			}
			// This mint is a disposable HEAD label, not an alternate volume
			// creator. No VOLUME, lifecycle identity or real volume root is used.
			if len(creates) != 1 {
				t.Fatalf("probe created %d entries; want only its disposable HEAD", len(creates))
			}
			created := creates[0]
			name := path.Base(created.Directory)
			probeID := strings.TrimPrefix(name, ".startup-head-probe-")
			if !created.OExcl || path.Dir(created.Directory) != "/blocks" || name == probeID || len(probeID) != 32 || created.Entry.GetName() != layout.HeadName || string(created.Entry.Extended[layoutVolume]) != probeID {
				t.Fatalf("probe mint escaped its exclusive HEAD namespace: %+v", created)
			}
			if updates != 1 {
				t.Fatalf("wrong-generation exchanges=%d want1", updates)
			}
			f.store.mu.Lock()
			defer f.store.mu.Unlock()
			wantEntries := 1
			if mode == "cleanup-head-error" {
				wantEntries = 2
			}
			if len(f.store.entries) != wantEntries {
				t.Fatalf("store changed: %d entries", len(f.store.entries))
			}
			for p, e := range f.store.entries {
				if mode == "cleanup-head-error" && strings.Contains(p, "/.startup-head-probe-") && path.Base(p) == "HEAD" {
					continue
				}
				if p != "/blocks/existing/keep" || string(e.Content) != "untouched" {
					t.Fatalf("probe leftover or unrelated change: %s", path.Clean(p))
				}
			}
		})
	}
}

// A probe abandoned between create and cleanup (or between its two deletes)
// is removed at the next start. A real volume with a near-matching name stays.
func TestConditionalHeadNextStartCleansCrashLeftovers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		f, b := newFakeFiler(), newFakeBlobs()
		c, err := NewBCatalog(f, b, "/blocks")
		if err != nil {
			t.Fatal(err)
		}
		id, err := layout.ParseVolumeID(strings.Repeat("1", 32))
		if err != nil {
			t.Fatal(err)
		}
		abandoned := ".startup-head-probe-" + id.String()
		empty := ".startup-head-probe-" + strings.Repeat("2", 32)
		for _, name := range []string{abandoned, empty} {
			if err := f.CreateEntry(ctx, "/blocks", &filerpb.Entry{Name: name, IsDirectory: true}, true); err != nil {
				t.Fatal(err)
			}
		}
		st, err := NewLayoutStore(f, b, path.Join("/blocks", abandoned), id)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.UpdateHead(ctx, 0, layout.Unclaimed(id, nil), layout.CauseCreate); err != nil {
			t.Fatal(err)
		}
		// Even a dot-prefixed valid volume name gets the extra '-<8 hex>'
		// suffix, which cannot be the probe's uninterrupted 32-hex suffix.
		real := VolumeRef{Name: ".startup-head-probe-" + id.String()[:24], ID: id}
		if real.Dir() == abandoned {
			t.Fatal("probe namespace overlaps a volume directory")
		}
		if _, err := c.CreateVolume(ctx, real, layout.Geometry{SizeBytes: 4096, BlockSize: 4096, ChunkBytes: 4096}); err != nil {
			t.Fatal(err)
		}
		if err := f.CreateEntry(ctx, "/blocks", &filerpb.Entry{Name: real.Dir(), IsDirectory: true}, true); err != nil {
			t.Fatal(err)
		}
		before, found, err := c.ReadHead(ctx, real)
		if err != nil || !found {
			t.Fatalf("real volume before: found=%v err=%v", found, err)
		}
		if err := c.checkConditionalHead(ctx); err != nil {
			t.Fatal(err)
		}
		// DialBCatalog runs this sweep in the background after admission.
		if err := c.cleanStartupProbes(ctx); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{abandoned, empty} {
			if _, err := f.LookupEntry(ctx, "/blocks", name); !errors.Is(err, ErrNotFound) {
				t.Fatalf("crash probe directory remains %s: %v", name, err)
			}
			if _, err := f.LookupEntry(ctx, path.Join("/blocks", name), layout.HeadName); !errors.Is(err, ErrNotFound) {
				t.Fatalf("crash probe HEAD remains %s: %v", name, err)
			}
		}
		after, found, err := c.ReadHead(ctx, real)
		if err != nil || !found || after.Gen != before.Gen || after.VolumeID != before.VolumeID {
			t.Fatalf("real volume changed: %+v %v", after, err)
		}
		if _, err := c.ReadVolume(ctx, real); err != nil {
			t.Fatalf("real VOLUME changed: %v", err)
		}
	})
}

func TestConditionalHeadSweepWaitsAndLeavesNewProbes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		f := newFakeFiler()
		c, err := NewBCatalog(f, newFakeBlobs(), "/blocks")
		if err != nil {
			t.Fatal(err)
		}
		old := startupProbePrefix + strings.Repeat("3", 32)
		fresh := startupProbePrefix + strings.Repeat("4", 32)
		put := func(name string) {
			t.Helper()
			if err := f.CreateEntry(ctx, "/blocks", &filerpb.Entry{Name: name, IsDirectory: true}, true); err != nil {
				t.Fatal(err)
			}
		}
		put(old)
		done := make(chan error, 1)
		go func() { done <- c.cleanStartupProbes(ctx) }()
		synctest.Wait()
		time.Sleep(startupProbeTimeout + startupProbeCleanupTimeout - time.Nanosecond)
		if _, err := f.LookupEntry(ctx, "/blocks", old); err != nil {
			t.Fatalf("observed probe removed before grace: %v", err)
		}
		put(fresh)
		time.Sleep(time.Nanosecond)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if _, err := f.LookupEntry(ctx, "/blocks", old); !errors.Is(err, ErrNotFound) {
			t.Fatalf("old probe remains: %v", err)
		}
		if _, err := f.LookupEntry(ctx, "/blocks", fresh); err != nil {
			t.Fatalf("new probe removed: %v", err)
		}
	})
}

func TestCatalogStartupDoesNotWaitForUndeletableProbe(t *testing.T) {
	srv := grpc.NewServer()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &conditionalProbeServer{store: newFakeFiler(), mode: "cleanup-head-error"}
	leftover := startupProbePrefix + strings.Repeat("5", 32)
	if err := f.store.CreateEntry(context.Background(), "/blocks", &filerpb.Entry{Name: leftover, IsDirectory: true}, true); err != nil {
		t.Fatal(err)
	}
	filerpb.RegisterSeaweedFilerServer(srv, f)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	_, port, _ := net.SplitHostPort(lis.Addr().String())
	f.masters = []string{startMaster(t, &nodesMaster{filers: []string{"127.0.0.1:8888." + port}})}
	// Readiness must fit this budget even though the leftover sweep waits 15 s
	// and deletion of every probe HEAD fails. No wider startup timeout is needed.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cat, client, err := DialBCatalog(ctx, SWFSConfig{FilerGRPC: lis.Addr().String(), AssignPath: "/blocks"})
	if client != nil {
		defer client.Close()
	}
	if err != nil || cat == nil {
		t.Fatalf("leftover delayed catalog readiness: %v", err)
	}
	if _, err := f.store.LookupEntry(ctx, "/blocks", leftover); err != nil {
		t.Fatalf("undeletable leftover disappeared: %v", err)
	}
}

// The actual DialBCatalog path must retain the timed-out RPC cause so the
// holder can distinguish a retryable startup probe timeout from capacity.
func TestCatalogStartupProbePreservesDeadlineCause(t *testing.T) {
	srv := grpc.NewServer()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &conditionalProbeServer{store: newFakeFiler(), mode: "create-deadline"}
	filerpb.RegisterSeaweedFilerServer(srv, f)
	joined := make(chan struct{})
	go func() { defer close(joined); _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		select {
		case <-joined:
		case <-time.After(time.Second):
			t.Error("filer did not stop")
		}
	})
	_, port, _ := net.SplitHostPort(lis.Addr().String())
	f.masters = []string{startMaster(t, &nodesMaster{filers: []string{"127.0.0.1:8888." + port}})}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cat, client, err := DialBCatalog(ctx, SWFSConfig{FilerGRPC: lis.Addr().String(), AssignPath: "/blocks"})
	if client != nil {
		defer client.Close()
	}
	if cat != nil || !errors.Is(err, ErrConditionalHead) || status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("startup lost deadline cause: catalog=%v err=%v code=%s", cat, err, status.Code(err))
	}
}

// An unavailable filer fails the census before any conditional HEAD probe.
func TestCatalogStartupUnreachableFilerKeepsTransportCause(t *testing.T) {
	srv := grpc.NewServer()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	filerpb.RegisterSeaweedFilerServer(srv, &configFiler{err: status.Error(codes.Unavailable, "filer unreachable")})
	joined := make(chan struct{})
	go func() { defer close(joined); _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		select {
		case <-joined:
		case <-time.After(time.Second):
			t.Error("filer did not stop")
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	cat, client, err := DialBCatalog(ctx, SWFSConfig{FilerGRPC: lis.Addr().String(), AssignPath: "/blocks"})
	if client != nil {
		defer client.Close()
	}
	if cat != nil || !errors.Is(err, ErrNotSingleFiler) || errors.Is(err, ErrConditionalHead) || status.Code(err) != codes.Unavailable {
		t.Fatalf("unreachable filer lost its own phase/cause: catalog=%v error=%v code=%s", cat, err, status.Code(err))
	}
}
