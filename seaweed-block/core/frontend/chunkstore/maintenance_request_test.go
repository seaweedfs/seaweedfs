package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"path"
	"testing"
	"testing/synctest"
	"time"
)

type maintenanceDeadlineClient struct {
	filerpb.SeaweedFilerClient
	calls     int
	deadlines []time.Duration
}

func (c *maintenanceDeadlineClient) LookupDirectoryEntry(ctx context.Context, r *filerpb.LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*filerpb.LookupDirectoryEntryResponse, error) {
	c.calls++
	dl, ok := ctx.Deadline()
	if ok {
		c.deadlines = append(c.deadlines, time.Until(dl))
	}
	if c.calls < 3 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return &filerpb.LookupDirectoryEntryResponse{Entry: &filerpb.Entry{Name: r.Name}}, nil
}
func TestMaintenanceLookupRetriesItsOwnDeadlineWithoutProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		progress := 0
		ctx = layout.WithMaintenanceProgress(ctx, func(layout.MaintenancePosition) { progress++ })
		client := &maintenanceDeadlineClient{}
		sw := &SWFS{fc: client}
		_, err := sw.LookupEntry(ctx, "/v/pool/0", "chunk")
		if err != nil || client.calls != 3 {
			t.Fatalf("request did not retry independently of the pass: calls=%d err=%v", client.calls, err)
		}
		for _, d := range client.deadlines {
			if d != 30*time.Second {
				t.Fatalf("per-call deadline=%v; want 30s", d)
			}
		}
		if progress != 0 {
			t.Fatal("request retries renewed object progress")
		}
	})
}

func TestOrdinaryLookupKeepsItsCallerDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		client := &maintenanceDeadlineClient{calls: 2}
		sw := &SWFS{fc: client}
		if _, err := sw.LookupEntry(ctx, "/v/pool/0", "chunk"); err != nil {
			t.Fatal(err)
		}
		if len(client.deadlines) != 1 || client.deadlines[0] != 3*time.Minute {
			t.Fatalf("non-maintenance request changed: %v", client.deadlines)
		}
	})
}

// The first exclusive create lands, but its reply is lost. A second call would
// answer EXISTS; that must not prove the first call's fid was unused.
type maintenanceLostCreateClient struct {
	filerpb.SeaweedFilerClient
	f        Filer
	calls    int
	deadline time.Duration
}

func (c *maintenanceLostCreateClient) CreateEntry(ctx context.Context, r *filerpb.CreateEntryRequest, _ ...grpc.CallOption) (*filerpb.CreateEntryResponse, error) {
	c.calls++
	if dl, ok := ctx.Deadline(); ok {
		c.deadline = time.Until(dl)
	}
	if err := c.f.CreateEntry(ctx, r.Directory, r.Entry, r.OExcl); err != nil {
		if errors.Is(err, ErrExists) {
			return &filerpb.CreateEntryResponse{ErrorCode: filerpb.FilerError_ENTRY_ALREADY_EXISTS}, nil
		}
		return nil, err
	}
	<-ctx.Done()
	return nil, status.Error(codes.DeadlineExceeded, "applied, reply lost")
}

type maintenanceCreateFiler struct {
	Filer
	sw *SWFS
}

func (f maintenanceCreateFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, exclusive bool) error {
	return f.sw.CreateEntry(ctx, dir, e, exclusive)
}
func TestMaintenanceUnknownCreateKeepsLinkedUploadAndSettles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, f, base := layoutStoreFixture(t)
		blobs := &layoutCleanupBlobs{fakeBlobs: base}
		s.b = blobs
		client := &maintenanceLostCreateClient{f: f}
		s.f = maintenanceCreateFiler{Filer: f, sw: &SWFS{fc: client}}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		ctx = layout.WithMaintenanceProgress(ctx, func(layout.MaintenancePosition) { t.Error("mutation attempt earned progress") })
		raw := []byte("keep the applied exclusive create")
		n := layout.NameChunk(3, raw)
		err := s.Create(ctx, n.Path(), raw, "writer")
		if len(blobs.deleted) != 0 {
			t.Fatalf("linked fid reclaimed: %v", blobs.deleted)
		}
		if status.Code(err) != codes.DeadlineExceeded || errors.Is(err, layout.ErrExists) || client.calls != 1 || client.deadline != 30*time.Second {
			t.Fatalf("unknown create changed outcome: err=%v calls=%d deadline=%v", err, client.calls, client.deadline)
		}
		got, found, err := s.Fetch(ctx, path.Join(s.root, n.Path()))
		if err != nil || !found || !bytes.Equal(got, raw) {
			t.Fatalf("linked data lost: %q %v %v", got, found, err)
		}
		if err := layout.EnsureObject(ctx, s, n.Path(), raw, "writer"); err != nil {
			t.Fatal(err)
		}
		puts, _, stored := blobs.counts()
		if puts != 1 || stored != 1 || client.calls != 1 {
			t.Fatalf("settlement repeated mutation: puts=%d stored=%d calls=%d", puts, stored, client.calls)
		}
	})
}

type maintenanceLostAssignClient struct {
	filerpb.SeaweedFilerClient
	calls int
}

func (c *maintenanceLostAssignClient) AssignVolume(ctx context.Context, _ *filerpb.AssignVolumeRequest, _ ...grpc.CallOption) (*filerpb.AssignVolumeResponse, error) {
	c.calls++
	<-ctx.Done()
	return nil, status.Error(codes.DeadlineExceeded, "assignment applied, reply lost")
}
func TestMaintenanceBlobPutDoesNotRepeatUnknownAssignment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		ctx = layout.WithMaintenanceProgress(ctx, func(layout.MaintenancePosition) { t.Error("unknown assignment is not progress") })
		client := &maintenanceLostAssignClient{}
		sw := &SWFS{fc: client}
		start := time.Now()
		_, err := sw.Put(ctx, []byte("payload"))
		if status.Code(err) != codes.DeadlineExceeded || client.calls != 1 || time.Since(start) != 30*time.Second {
			t.Fatalf("assignment repeated: calls=%d elapsed=%v err=%v", client.calls, time.Since(start), err)
		}
	})
}
