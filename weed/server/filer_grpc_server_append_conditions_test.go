package weed_server

import (
	"context"
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// newAppendConditionServer is a one-filer ring holding /data/app.log with
// inode 5 and one chunk, unless missing.
func newAppendConditionServer(t *testing.T, missing bool) (*FilerServer, *appendHoldStore) {
	t.Helper()
	fs, store := newAppendLockServer(t)
	store.once.Do(func() {}) // no lookup is parked
	if !missing {
		store.entries[appendLockTestPath] = fileEntryWithChunk(appendLockTestPath, 5, "2,0b02")
	}
	return fs, store
}

func conditionalAppend(fs *FilerServer, mustExist bool, inode uint64) (*filer_pb.AppendToEntryResponse, error) {
	return fs.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{
		Directory:     "/data",
		EntryName:     "app.log",
		Chunks:        []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 10}},
		MustExist:     mustExist,
		ExpectedInode: inode,
	})
}

func storedChunks(t *testing.T, store *appendHoldStore) []string {
	t.Helper()
	entry, err := store.renameTestStore.FindEntry(context.Background(), appendLockTestPath)
	if err != nil {
		return nil
	}
	var ids []string
	for _, c := range entry.GetChunks() {
		ids = append(ids, c.GetFileIdString())
	}
	return ids
}

// must_exist: an append to a name that holds no entry is refused with
// NotFound and creates nothing; without it the append creates the entry.
func TestAppendMustExistRefusesMissingEntry(t *testing.T) {
	fs, store := newAppendConditionServer(t, true)
	_, err := conditionalAppend(fs, true, 0)
	if status.Code(err) != codes.NotFound {
		t.Fatalf("append with must_exist to a missing entry: %v, want NotFound", err)
	}
	if got := storedChunks(t, store); got != nil {
		t.Fatalf("the refused append stored %v", got)
	}
}

// expected_inode: an append to a name whose entry was deleted and created
// again is refused with FailedPrecondition and stores nothing.
func TestAppendExpectedInodeRefusesReplacedEntry(t *testing.T) {
	fs, store := newAppendConditionServer(t, false)
	_, err := conditionalAppend(fs, true, 6)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("append expecting inode 6 to inode 5: %v, want FailedPrecondition", err)
	}
	if got := storedChunks(t, store); !slices.Equal(got, []string{"2,0b02"}) {
		t.Fatalf("stored chunks after the refusal = %v, want only 2,0b02", got)
	}
}

// Conditions that hold: the append is placed and the reply says they were
// checked. Without conditions the reply does not claim it.
func TestAppendWithConditionsReportsThemChecked(t *testing.T) {
	fs, store := newAppendConditionServer(t, false)
	resp, err := conditionalAppend(fs, true, 5)
	if err != nil || !resp.GetConditionsChecked() {
		t.Fatalf("append with conditions that hold: %v, %v; want placed and conditions_checked", resp, err)
	}
	if got := storedChunks(t, store); !slices.Equal(got, []string{"2,0b02", "3,01637037d6"}) {
		t.Fatalf("stored chunks = %v, want the record after 2,0b02", got)
	}
	resp, err = conditionalAppend(fs, false, 0)
	if err != nil || resp.GetConditionsChecked() {
		t.Fatalf("append without conditions: %v, %v; want placed, conditions_checked unset", resp, err)
	}
}

// lookedUp returns entry as a lookup sends it, which reads it from the bytes that
// a store keeps.
func lookedUp(t *testing.T, entry *filer.Entry) *filer_pb.Entry {
	t.Helper()
	value, err := entry.EncodeAttributesAndChunks()
	if err != nil {
		t.Fatal(err)
	}
	read := &filer.Entry{FullPath: entry.FullPath}
	if err := read.DecodeAttributesAndChunks(value); err != nil {
		t.Fatal(err)
	}
	return read.ToProtoEntry()
}

// The reply has the entry as a lookup would find it, and its log position: the
// caller need not look it up.
func TestAppendRepliesWithTheStoredEntry(t *testing.T) {
	fs, store := newAppendConditionServer(t, false)
	fs.filer.Signature = 41
	before := store.entries[appendLockTestPath]
	before.FileSize = before.Size()
	size := before.FileSize + 10
	resp, err := conditionalAppend(fs, true, 5)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := store.FindEntry(context.Background(), appendLockTestPath)
	if err != nil {
		t.Fatal(err)
	}
	if want := lookedUp(t, stored); !proto.Equal(resp.GetEntry(), want) || want.Attributes.FileSize != size {
		t.Fatalf("the reply has %v, a lookup finds %v, want %d bytes", resp.GetEntry(), want, size)
	}
	if resp.GetLogTsNs() == 0 || resp.GetLogSignature() != 41 {
		t.Fatalf("the reply's log position is %d of filer %d, want one of filer 41", resp.GetLogTsNs(), resp.GetLogSignature())
	}
}

// findFailStore fails every lookup of the appended path with an error that
// carries FailedPrecondition, as a store or a layer below it might.
type findFailStore struct{ *renameTestStore }

func (s *findFailStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	if string(p) == appendLockTestPath {
		return nil, status.Error(codes.FailedPrecondition, "store says no")
	}
	return s.renameTestStore.FindEntry(ctx, p)
}

// With conditions set, NotFound and FailedPrecondition mean a refused
// condition and nothing else: the caller keeps its bytes on them, so an error
// whose outcome it does not know must not carry them.
func TestAppendConditionCodesComeOnlyFromConditions(t *testing.T) {
	fs, store := newAppendConditionServer(t, false)
	fs.filer.Store = filer.NewFilerStoreWrapper(&findFailStore{store.renameTestStore})
	_, err := conditionalAppend(fs, true, 5)
	if err == nil {
		t.Fatal("append through a failing store succeeded")
	}
	if c := status.Code(err); c == codes.NotFound || c == codes.FailedPrecondition {
		t.Fatalf("store failure reached the caller as %v, which means a refused condition: %v", c, err)
	}
}

// The filer advertises the append conditions, so a mount can take the
// ordinary flush against one that does not check them.
func TestFilerAdvertisesAppendConditions(t *testing.T) {
	fs := newCheckWithMasterFilerServer()
	resp, err := fs.GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{})
	if err != nil {
		t.Fatalf("GetFilerConfiguration: %v", err)
	}
	if !slices.Contains(resp.GetCapabilities(), filer_pb.CapabilityAppendConditions) {
		t.Fatalf("capabilities %v lack %q", resp.GetCapabilities(), filer_pb.CapabilityAppendConditions)
	}
}

// An append's event carries the caller's signatures, as the other mutations'
// do, so the mount that made it knows it for its own.
func TestAppendEventCarriesSignatures(t *testing.T) {
	queue := &captureQueue{}
	swapNotificationQueue(t, queue)
	fs, _ := newAppendConditionServer(t, false)
	if _, err := fs.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{
		Directory:  "/data",
		EntryName:  "app.log",
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 10}},
		Signatures: []int32{42},
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	events := queue.snapshot()
	if len(events) != 1 || !slices.Contains(events[0].notification.GetSignatures(), 42) {
		t.Fatalf("append events = %v, want one carrying signature 42", events)
	}
}
