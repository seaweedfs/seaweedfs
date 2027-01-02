package filer

import (
	"context"
	"net/http"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// The server that a volume has just left does not have it. The delete waits for
// its next turn and reaches the server that has the volume now.
func TestDeleteFollowsAMovedVolume(t *testing.T) {
	withPersistedConfig(t, true)
	const onlyCopy, replicated = "3,01637037d6", "4,02637037d6"
	left, lookupBefore := startFsyncRecordingVolumeServer(t)
	stays, lookupStays := startFsyncRecordingVolumeServer(t)
	holder, lookupAfter := startFsyncRecordingVolumeServer(t)
	left.failCode = http.StatusInternalServerError
	left.failOnce[onlyCopy] = "volume 3 not found on 127.0.0.1:8080"
	left.failOnce[replicated] = "volume 4 not found on 127.0.0.1:8080"
	withReplica := func(lookup func([]string) (map[string]*operation.LookupResult, error)) func([]string) (map[string]*operation.LookupResult, error) {
		return func(vids []string) (map[string]*operation.LookupResult, error) {
			found, err := lookup(vids)
			if replica, _ := lookupStays([]string{"4"}); found["4"] != nil {
				found["4"].Locations = append(found["4"].Locations, replica["4"].Locations...)
			}
			return found, err
		}
	}

	f := newLedgerTestFiler(newStubFilerStore())
	f.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	f.DeleteUncommittedChunks(context.Background(), []*filer_pb.FileChunk{{FileId: onlyCopy}, {FileId: replicated}})
	f.FlushFileIdDeletionQueue(context.Background(), withReplica(lookupBefore))
	if pending, retries := f.pendingDeletionCount(), f.DeletionRetryQueue.Size(); pending != 2 || retries != 2 {
		t.Fatalf("%d deletions pending, %d to retry, want 2 and 2", pending, retries)
	}

	f.DeletionRetryQueue.lock.Lock()
	items := append([]*DeletionRetryItem(nil), f.DeletionRetryQueue.heap...)
	f.DeletionRetryQueue.lock.Unlock()
	f.processRetryBatch(items, withReplica(lookupAfter))
	for _, fileId := range []string{onlyCopy, replicated} {
		if len(holder.calls(fileId)) != 1 {
			t.Errorf("%s was deleted %d times where its volume is now", fileId, len(holder.calls(fileId)))
		}
	}
	if len(stays.calls(replicated)) != 2 {
		t.Errorf("the other replica was asked %d times, want 2", len(stays.calls(replicated)))
	}
	if pending := f.pendingDeletionCount(); pending != 0 {
		t.Errorf("%d deletions still pending", pending)
	}
}
