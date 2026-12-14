package seaweedfs

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
)

const (
	s3TableMaintenanceCompaction         = "icebergCompaction"
	s3TableMaintenanceSnapshotManagement = "icebergSnapshotManagement"
	s3TableMaintenanceUnreferencedFiles  = "icebergUnreferencedFileRemoval"
)

type s3TableMaintenanceSettings struct {
	IcebergCompaction              *s3TableCompactionSettings              `json:"icebergCompaction,omitempty"`
	IcebergSnapshotManagement      *s3TableSnapshotManagementSettings      `json:"icebergSnapshotManagement,omitempty"`
	IcebergUnreferencedFileRemoval *s3TableUnreferencedFileRemovalSettings `json:"icebergUnreferencedFileRemoval,omitempty"`
}

type s3TableCompactionSettings struct {
	Strategy         string `json:"strategy,omitempty"`
	TargetFileSizeMB *int64 `json:"targetFileSizeMB,omitempty"`
}

type s3TableSnapshotManagementSettings struct {
	MinSnapshotsToKeep  *int64 `json:"minSnapshotsToKeep,omitempty"`
	MaxSnapshotAgeHours *int64 `json:"maxSnapshotAgeHours,omitempty"`
}

type s3TableUnreferencedFileRemovalSettings struct {
	UnreferencedDays *int64 `json:"unreferencedDays,omitempty"`
	NonCurrentDays   *int64 `json:"nonCurrentDays,omitempty"`
}

type s3TableMaintenanceValue struct {
	Status   string                      `json:"status"`
	Settings *s3TableMaintenanceSettings `json:"settings,omitempty"`
}

type s3TableMaintenanceResponse struct {
	Configuration map[string]*s3TableMaintenanceValue `json:"configuration"`
}

func (c *iamClient) PutS3TableBucketMaintenanceConfiguration(ctx context.Context, arn string, value s3TableMaintenanceValue) error {
	request := struct {
		Value s3TableMaintenanceValue `json:"value"`
	}{Value: value}
	path := "/buckets/" + arn + "/maintenance/" + s3TableMaintenanceUnreferencedFiles
	if err := c.S3TablesRequest(ctx, http.MethodPut, path, nil, request, nil); err != nil {
		return fmt.Errorf("put S3 table bucket maintenance configuration: %w", err)
	}
	return nil
}

func (c *iamClient) GetS3TableBucketMaintenanceConfiguration(ctx context.Context, arn string) (map[string]*s3TableMaintenanceValue, error) {
	var response s3TableMaintenanceResponse
	path := "/buckets/" + arn + "/maintenance"
	if err := c.S3TablesRequest(ctx, http.MethodGet, path, nil, nil, &response); err != nil {
		return nil, fmt.Errorf("get S3 table bucket maintenance configuration: %w", err)
	}
	return response.Configuration, nil
}

func (c *iamClient) PutS3TableMaintenanceConfiguration(ctx context.Context, arn, namespace, name, maintenanceType string, value s3TableMaintenanceValue) error {
	request := struct {
		Value s3TableMaintenanceValue `json:"value"`
	}{Value: value}
	path := "/tables/" + arn + "/" + url.PathEscape(namespace) + "/" + url.PathEscape(name) + "/maintenance/" + url.PathEscape(maintenanceType)
	if err := c.S3TablesRequest(ctx, http.MethodPut, path, nil, request, nil); err != nil {
		return fmt.Errorf("put S3 table maintenance configuration: %w", err)
	}
	return nil
}

func (c *iamClient) GetS3TableMaintenanceConfiguration(ctx context.Context, arn, namespace, name string) (map[string]*s3TableMaintenanceValue, error) {
	var response s3TableMaintenanceResponse
	path := "/tables/" + arn + "/" + url.PathEscape(namespace) + "/" + url.PathEscape(name) + "/maintenance"
	if err := c.S3TablesRequest(ctx, http.MethodGet, path, nil, nil, &response); err != nil {
		return nil, fmt.Errorf("get S3 table maintenance configuration: %w", err)
	}
	return response.Configuration, nil
}
