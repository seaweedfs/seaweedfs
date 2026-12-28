package filer

import (
	"context"
	"maps"
	"net/http"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// The id of a failed upload can be that of a chunk another upload has stored.
// What the failed one may have left is deleted with its cookie, also by a filer
// that has restarted since, and the other's chunk stays.
func TestFailedUploadsAreDeletedByTheirCookies(t *testing.T) {
	withPersistedConfig(t, true)
	util.GetViper().Set("filer.deleteQueue.recoveryGrace", time.Duration(0))
	const taken, left, uncommitted = "3,01637037d6", "3,02637037d6", "3,03637037d6"
	volume, lookup := startFsyncRecordingVolumeServer(t)
	volume.failOnce[taken], volume.failCode = "File Random Cookie does not match.", http.StatusBadRequest
	asked := map[string]bool{}
	volume.inFlight = func(req *volume_server_pb.BatchDeleteRequest) {
		volume.mu.Lock()
		defer volume.mu.Unlock()
		for _, fileId := range req.FileIds {
			asked[fileId] = !req.SkipCookieCheck
		}
	}

	store := newStubFilerStore()
	stopped := newLedgerTestFiler(store)
	stopped.DeleteFailedUploads(taken, left)
	stopped.DeleteUncommittedChunks(context.Background(), []*filer_pb.FileChunk{{FileId: uncommitted}})
	stopped.snapshotDeletionLedger()

	f := newLedgerTestFiler(store)
	f.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	f.reloadDeletionLedger()
	for deadline := time.Now().Add(5 * time.Second); f.pendingDeletionCount() > 0 && time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		f.FlushFileIdDeletionQueue(context.Background(), lookup)
	}
	volume.mu.Lock()
	defer volume.mu.Unlock()
	if want := map[string]bool{taken: true, left: true, uncommitted: false}; !maps.Equal(asked, want) {
		t.Fatalf("deletes with a cookie check %v, want %v", asked, want)
	}
	if pending, retries := f.pendingDeletionCount(), f.DeletionRetryQueue.Size(); pending != 0 || retries != 0 {
		t.Fatalf("%d deletions pending, %d to retry", pending, retries)
	}
}

// Another upload's chunk at one server does not keep the one a failed upload has
// left at another.
func TestFailedUploadDeletedWhereItIsStored(t *testing.T) {
	holder, lookup := startFsyncRecordingVolumeServer(t)
	other, lookupOther := startFsyncRecordingVolumeServer(t)
	const fileId = "3,01637037d6"
	other.failOnce[fileId], other.failCode = "File Random Cookie does not match.", http.StatusBadRequest
	both, _ := lookup([]string{"3"})
	at, _ := lookupOther([]string{"3"})
	both["3"].Locations = append(both["3"].Locations, at["3"].Locations...)

	outcome := deleteFilesAndClassify(context.Background(), grpc.WithTransportCredentials(insecure.NewCredentials()),
		[]string{failedUploadMark + fileId}, nil, func([]string) (map[string]*operation.LookupResult, error) { return both, nil })[failedUploadMark+fileId]
	if outcome.status != deletionOutcomeSuccess || len(holder.calls(fileId)) != 1 || len(other.calls(fileId)) != 1 {
		t.Fatalf("outcome %+v, asked %v and %v", outcome, holder.calls(fileId), other.calls(fileId))
	}
}
