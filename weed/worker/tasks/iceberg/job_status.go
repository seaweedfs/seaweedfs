package iceberg

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// buildJobStatus folds the operations this job ran into the AWS job types that
// govern them. Operations that did not run are left out so a partial run does
// not erase what an earlier one recorded.
func buildJobStatus(opErrors map[string]error, ranAt time.Time) s3tables.MaintenanceJobStatus {
	jobStatus := s3tables.MaintenanceJobStatus{}

	for op, opErr := range opErrors {
		jobType := maintenanceJobType(op)
		if jobType == "" {
			continue
		}

		value, ok := jobStatus[jobType]
		if !ok {
			timestamp := ranAt
			value = &s3tables.MaintenanceJobStatusValue{
				Status:           s3tables.MaintenanceJobStatusSuccessful,
				LastRunTimestamp: &timestamp,
			}
			jobStatus[jobType] = value
		}

		// Several operations can map to one job type; one failure fails the type.
		if opErr != nil && value.Status != s3tables.MaintenanceJobStatusFailed {
			value.Status = s3tables.MaintenanceJobStatusFailed
			value.FailureMessage = opErr.Error()
		}
	}

	return jobStatus
}

// recordJobStatus merges this job's outcome into the stored status of
// tableUUID, the table the job ran on.
// Status is advisory, so a lost race is logged rather than failing a job whose
// work already committed.
func recordJobStatus(
	ctx context.Context,
	client filer_pb.SeaweedFilerClient,
	bucketName, tablePath, tableUUID string,
	jobStatus s3tables.MaintenanceJobStatus,
) {
	if len(jobStatus) == 0 {
		return
	}

	tableDir := path.Join(s3tables.TablesPath, bucketName, tablePath)
	err := s3tables.MutateCatalogEntry(ctx, client, tableDir, nil, func(entry *filer_pb.Entry) error {
		if err := requireUnclaimedRecord(entry, ""); err != nil {
			return err
		}
		// a table dropped or renamed while its job ran leaves no table at the
		// name: a directory an attribute would keep taken, or a view since
		if _, ok := entry.Extended[s3tables.ExtendedKeyMetadata]; !ok || s3tables.EntryType(entry.Extended) == s3tables.EntryTypeView {
			return filer_pb.ErrNotFound
		}
		// or another table has been created at the name since
		if stored := s3tables.RecordTableUUID(entry); stored != "" && !s3tables.SameTableUUID(stored, tableUUID) {
			return fmt.Errorf("table %s is now table %s, not %s", entry.Name, stored, tableUUID)
		}
		current := entry.Extended[s3tables.ExtendedKeyMaintenanceStatus]
		merged := s3tables.MaintenanceJobStatus{}
		if len(current) > 0 {
			if err := json.Unmarshal(current, &merged); err != nil {
				glog.V(1).Infof("iceberg maintenance: replacing unreadable job status on %s/%s: %v", bucketName, tablePath, err)
				merged = s3tables.MaintenanceJobStatus{}
			}
		}
		for jobType, value := range jobStatus {
			merged[jobType] = value
		}
		data, err := json.Marshal(merged)
		if err != nil {
			return err
		}
		entry.Extended[s3tables.ExtendedKeyMaintenanceStatus] = data
		return nil
	})
	if err != nil {
		glog.V(1).Infof("iceberg maintenance: cannot record job status for %s/%s: %v", bucketName, tablePath, err)
	}
}
