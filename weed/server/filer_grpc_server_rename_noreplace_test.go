package weed_server

import (
	"context"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// fail_if_target_exists: a rename onto an existing target is refused before
// anything moves, and a rename to a free name says on every response that the
// condition was checked.
func TestStreamRenameFailIfTargetExists(t *testing.T) {
	store := newInPlaceRenameStore()
	store.entries["/dir/dst.txt"] = fileEntryWithChunk("/dir/dst.txt", 202, "2,0b02")
	swapNotificationQueue(t, &captureQueue{})
	f := newRenameTestFiler(t, store)
	server := &FilerServer{filer: f, entryLockTable: util.NewLockTable[util.FullPath]()}

	stream := &inPlaceRenameStream{}
	err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/dir", OldName: "src.txt", NewDirectory: "/dir", NewName: "dst.txt", FailIfTargetExists: true,
	}, stream)
	if err == nil {
		t.Fatal("rename onto an existing target with fail_if_target_exists succeeded")
	}
	if len(stream.sent) != 0 {
		t.Fatalf("refused rename sent %+v", stream.sent)
	}
	if src, err := store.FindEntry(context.Background(), "/dir/src.txt"); err != nil || src.Attr.Inode != 101 {
		t.Fatalf("source after the refusal: %v, %v", src, err)
	}
	if dst, err := store.FindEntry(context.Background(), "/dir/dst.txt"); err != nil || dst.Attr.Inode != 202 {
		t.Fatalf("target after the refusal: %v, %v", dst, err)
	}

	stream = &inPlaceRenameStream{}
	if err := server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/dir", OldName: "src.txt", NewDirectory: "/dir", NewName: "free.txt", FailIfTargetExists: true,
	}, stream); err != nil {
		t.Fatalf("rename to a free name: %v", err)
	}
	if len(stream.sent) == 0 {
		t.Fatal("rename to a free name sent nothing")
	}
	for i, resp := range stream.sent {
		if !resp.GetFailIfTargetExistsChecked() {
			t.Fatalf("response %d does not say fail_if_target_exists was checked: %+v", i, resp)
		}
	}
}

// The filer advertises the check, so a mount can refuse before sending, and that
// it takes such a rename by its target, so a filer sends one only where it is
// taken.
func TestFilerAdvertisesRenameNoReplace(t *testing.T) {
	fs := newCheckWithMasterFilerServer()
	resp, err := fs.GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{})
	if err != nil {
		t.Fatalf("GetFilerConfiguration: %v", err)
	}
	for _, capability := range []string{filer_pb.CapabilityRenameNoReplace, filer_pb.CapabilityRenameByTarget} {
		if !slices.Contains(resp.GetCapabilities(), capability) {
			t.Fatalf("capabilities %v lack %q", resp.GetCapabilities(), capability)
		}
	}
}

// The filer runs a directory's rename again that collided with another write
// (TestRenameOfDirectoryRunsAgainAfterConcurrentWrite), and says so: a mount
// may then save a directory's times in the background.
func TestFilerAdvertisesThatARenameRunsAgain(t *testing.T) {
	resp, err := newCheckWithMasterFilerServer().GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{})
	if err != nil {
		t.Fatalf("GetFilerConfiguration: %v", err)
	}
	if !slices.Contains(resp.GetCapabilities(), filer_pb.CapabilityRenameRunsAgain) {
		t.Fatalf("capabilities %v lack %q", resp.GetCapabilities(), filer_pb.CapabilityRenameRunsAgain)
	}
}
