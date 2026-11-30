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
	updates int
	creates []*filerpb.CreateEntryRequest
}

func (f *conditionalProbeServer) CreateEntry(ctx context.Context, r *filerpb.CreateEntryRequest) (*filerpb.CreateEntryResponse, error) {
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
	f.updates++
	mode := f.mode
	f.mu.Unlock()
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
	e, err := f.store.LookupEntry(ctx, r.Directory, r.Name)
	if err != nil {
		return nil, status.Error(codes.NotFound, err.Error())
	}
	return &filerpb.LookupDirectoryEntryResponse{Entry: e}, nil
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
	for _, mode := range []string{"ignores-conditions", "mutates-then-refuses", "transport-error", "not-found", "conditional-filer", "cleanup-head-error", "cleanup-dir-error"} {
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
			if mode != "conditional-filer" && !strings.HasPrefix(mode, "cleanup-") {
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
			updates := f.updates
			creates := append([]*filerpb.CreateEntryRequest(nil), f.creates...)
			f.mu.Unlock()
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
