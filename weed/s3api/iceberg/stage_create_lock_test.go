package iceberg

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// Removing a stage-create leaves a file under Object Lock in place, with the marker
// that a later clean-up finds it by.
func TestRemovingAStageCreateKeepsLockedFiles(t *testing.T) {
	e := newConflictEnv(t)
	rec := e.createTable(conflictTableBody("col", `"stage-create":true`))
	if rec.Code != http.StatusOK {
		t.Fatalf("stage create = %d (%s)", rec.Code, rec.Body.String())
	}
	tableUUID := uuid.MustParse(decodeCreated(t, rec).Metadata.TableUUID)
	dir := metadataDirPath(conflictBucket, stageCreateStagedTablePath([]string{conflictNamespace}, conflictTable, tableUUID))
	e.retain(dir, "v1.metadata.json")

	if err := e.server.deleteStageCreate(t.Context(), conflictBucket, []string{conflictNamespace}, conflictTable, tableUUID); !errors.Is(err, s3tables.ErrObjectLocked) {
		t.Errorf("deleteStageCreate: %v, want %v", err, s3tables.ErrObjectLocked)
	}
	markerDir, markerName := stageCreateMarkerDir(conflictBucket, []string{conflictNamespace}, conflictTable), tableUUID.String()+".json"
	if e.filer.Get(markerDir, markerName) == nil {
		t.Fatal("the marker was removed")
	}
	expired, err := json.Marshal(stageCreateMarker{TableUUID: tableUUID.String(), ExpiresAt: time.Unix(1, 0).UTC().Format(time.RFC3339Nano)})
	if err != nil {
		t.Fatal(err)
	}
	if err := filer_pb.CreateEntry(t.Context(), e.filer.Client, &filer_pb.CreateEntryRequest{Directory: markerDir,
		Entry: &filer_pb.Entry{Name: markerName, Content: expired}}); err != nil {
		t.Fatal(err)
	}
	prune := func() {
		t.Helper()
		if err := e.server.pruneExpiredStageCreateMarkers(t.Context(), conflictBucket, []string{conflictNamespace}, conflictTable); err != nil {
			t.Errorf("pruneExpiredStageCreateMarkers: %v", err)
		}
	}
	prune()
	if e.filer.Get(dir, "v1.metadata.json") == nil {
		t.Error("the locked file was removed")
	}
	if e.filer.Get(markerDir, markerName) == nil {
		t.Error("the expired marker was removed without its stage")
	}

	e.filer.Get(dir, "v1.metadata.json").Extended = nil
	prune()
	if e.filer.Get(dir, "v1.metadata.json") != nil || e.filer.Get(markerDir, markerName) != nil {
		t.Error("the stage is left after its lock has ended")
	}
}
