package weed_server

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
)

// directCreateClient sends CreateEntry to fs in process, so a test can check
// how the client helper reports the filer's answer.
type directCreateClient struct {
	filer_pb.SeaweedFilerClient
	fs *FilerServer
}

func (c directCreateClient) CreateEntry(ctx context.Context, in *filer_pb.CreateEntryRequest, _ ...grpc.CallOption) (*filer_pb.CreateEntryResponse, error) {
	return c.fs.CreateEntry(ctx, in)
}

func newRequireNoTtlServer(t *testing.T) (*FilerServer, *renameTestStore) {
	t.Helper()
	store := newRenameTestStore()
	store.entries[ttlRulePrefix] = newDirectoryEntry(ttlRulePrefix, 10)
	return &FilerServer{
		filer:          newRenameTestFiler(t, store),
		option:         &FilerOption{},
		entryLockTable: util.NewLockTable[util.FullPath](),
	}, store
}

func noTtlCreate(name string, ttlSec int32) *filer_pb.CreateEntryRequest {
	return &filer_pb.CreateEntryRequest{
		Directory:    "/buckets/ttl",
		RequireNoTtl: true,
		Entry: &filer_pb.Entry{
			Name:       name,
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, TtlSec: ttlSec},
		},
	}
}

func TestCreateEntryRequireNoTtlAcrossRuleChanges(t *testing.T) {
	fs, store := newRequireNoTtlServer(t)
	ctx := context.Background()
	stored := func(name string) bool {
		_, err := store.FindEntry(ctx, util.FullPath(ttlRulePrefix+name))
		return err == nil
	}

	resp, err := fs.CreateEntry(ctx, noTtlCreate("before-rule", 0))
	if err != nil || resp.ErrorCode != filer_pb.FilerError_OK || !stored("before-rule") {
		t.Fatalf("no rule: resp=%v err=%v, want the entry stored", resp, err)
	}

	addTtlRule(t, fs.filer)
	resp, err = fs.CreateEntry(ctx, noTtlCreate("under-rule", 0))
	if err != nil || resp.ErrorCode != filer_pb.FilerError_TTL_NOT_ALLOWED {
		t.Fatalf("rule added: resp=%v err=%v, want TTL_NOT_ALLOWED", resp, err)
	}
	if stored("under-rule") {
		t.Fatal("a refused create was stored")
	}
	if _, err := filer_pb.CreateEntryWithResponse(ctx, directCreateClient{fs: fs}, noTtlCreate("under-rule", 0)); !errors.Is(err, filer_pb.ErrTtlNotAllowed) || errors.Is(err, filer_pb.ErrPreconditionFailed) {
		t.Fatalf("client error %v, want ErrTtlNotAllowed only", err)
	}
	plain := noTtlCreate("inherits", 0)
	plain.RequireNoTtl = false
	if resp, err = fs.CreateEntry(ctx, plain); err != nil || resp.ErrorCode != filer_pb.FilerError_OK {
		t.Fatalf("create without the flag: resp=%v err=%v", resp, err)
	}

	fs.filer.FilerConf.DeleteLocationConf(ttlRulePrefix)
	if resp, err = fs.CreateEntry(ctx, noTtlCreate("after-rule", 0)); err != nil || resp.ErrorCode != filer_pb.FilerError_OK || !stored("after-rule") {
		t.Fatalf("rule removed: resp=%v err=%v, want the entry stored", resp, err)
	}
	if resp, err = fs.CreateEntry(ctx, noTtlCreate("own-ttl", 60)); err != nil || resp.ErrorCode != filer_pb.FilerError_TTL_NOT_ALLOWED {
		t.Fatalf("entry with its own ttl: resp=%v err=%v, want TTL_NOT_ALLOWED", resp, err)
	}
}

func TestAssignVolumeRequireNoTtlAcrossRuleChanges(t *testing.T) {
	fs, _ := newRequireNoTtlServer(t)
	ctx := context.Background()
	req := &filer_pb.AssignVolumeRequest{Path: ttlRulePrefix + "chunk", RequireNoTtl: true}

	if _, err := fs.resolveAssignStorageOption(ctx, req); err != nil {
		t.Fatalf("no rule: %v", err)
	}

	addTtlRule(t, fs.filer)
	resp, err := fs.AssignVolume(ctx, req)
	if err != nil || resp.ErrorCode != filer_pb.FilerError_TTL_NOT_ALLOWED || resp.FileId != "" {
		t.Fatalf("rule added: resp=%v err=%v, want TTL_NOT_ALLOWED", resp, err)
	}
	if err := filer_pb.AssignVolumeResponseError(resp); !errors.Is(err, filer_pb.ErrTtlNotAllowed) {
		t.Fatalf("AssignVolumeResponseError = %v, want ErrTtlNotAllowed", err)
	}
	inherit := &filer_pb.AssignVolumeRequest{Path: req.Path}
	if so, err := fs.resolveAssignStorageOption(ctx, inherit); err != nil || so.TtlSeconds != 180 {
		t.Fatalf("without the flag: so=%+v err=%v, want the rule's ttl", so, err)
	}

	fs.filer.FilerConf.DeleteLocationConf(ttlRulePrefix)
	if _, err := fs.resolveAssignStorageOption(ctx, req); err != nil {
		t.Fatalf("rule removed: %v", err)
	}
	explicit := &filer_pb.AssignVolumeRequest{Path: req.Path, TtlSec: 60, RequireNoTtl: true}
	if resp, err := fs.AssignVolume(ctx, explicit); err != nil || resp.ErrorCode != filer_pb.FilerError_TTL_NOT_ALLOWED {
		t.Fatalf("explicit ttl: resp=%v err=%v, want TTL_NOT_ALLOWED", resp, err)
	}
}
