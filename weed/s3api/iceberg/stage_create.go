package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

const (
	stageCreateMarkerDirName = s3tables.StagedTablesDirName
	// Keep staged markers long enough to avoid deleting in-progress create transactions.
	stageCreateMarkerTTL = 72 * time.Hour
	stageListPageSize    = 1024

	// A cleanup holds the location it deletes with a marker of its own, under a
	// name that no namespace can have, and ends before that expires.
	cleanupMarkerNamespace = ".cleanup"
	cleanupMarkerName      = "location"
	cleanupMarkerTTL       = 15 * time.Minute
)

type stageCreateMarker struct {
	TableUUID              string `json:"table_uuid"`
	Location               string `json:"location"`
	StagedMetadataLocation string `json:"staged_metadata_location,omitempty"`
	CreatedAt              string `json:"created_at"`
	ExpiresAt              string `json:"expires_at"`
}

func stageCreateMarkerNamespaceKey(namespace []string) string {
	return url.PathEscape(encodeNamespace(namespace))
}

func stageCreateMarkerDir(bucketName string, namespace []string, tableName string) string {
	return path.Join(s3tables.TablesPath, bucketName, stageCreateMarkerDirName, stageCreateMarkerNamespaceKey(namespace), tableName)
}

func stageCreateStagedTablePath(namespace []string, tableName string, tableUUID uuid.UUID) string {
	return path.Join(stageCreateMarkerDirName, stageCreateMarkerNamespaceKey(namespace), tableName, tableUUID.String())
}

func (s *Server) pruneExpiredStageCreateMarkers(ctx context.Context, bucketName string, namespace []string, tableName string) error {
	opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	markerDir := stageCreateMarkerDir(bucketName, namespace, tableName)
	now := time.Now().UTC()

	return s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		stream, err := client.ListEntries(opCtx, &filer_pb.ListEntriesRequest{
			Directory: markerDir,
			Limit:     1024,
		})
		if err != nil {
			if errors.Is(err, filer_pb.ErrNotFound) || strings.Contains(strings.ToLower(err.Error()), "not found") {
				return nil
			}
			return err
		}

		for {
			resp, recvErr := stream.Recv()
			if recvErr == io.EOF {
				return nil
			}
			if recvErr != nil {
				return recvErr
			}
			if resp.Entry == nil || resp.Entry.IsDirectory || len(resp.Entry.Content) == 0 {
				continue
			}

			var marker stageCreateMarker
			if err := json.Unmarshal(resp.Entry.Content, &marker); err != nil {
				continue
			}
			expiresAt, err := time.Parse(time.RFC3339Nano, marker.ExpiresAt)
			if err != nil || !expiresAt.Before(now) {
				continue
			}

			// The marker stays with files under Object Lock, for a later try.
			if err := removeStageCreate(opCtx, client, markerDir, strings.TrimSuffix(resp.Entry.Name, ".json")); err != nil && !errors.Is(err, s3tables.ErrObjectLocked) {
				return err
			}
		}
	})
}

// loadLatestStageCreateMarker returns the newest live marker for the table.
// Each stage has a location of its own, so given the table UUID a commit
// assigns, only the marker staged with that UUID is returned.
func (s *Server) loadLatestStageCreateMarker(ctx context.Context, bucketName string, namespace []string, tableName string, tableUUID string) (*stageCreateMarker, error) {
	opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	markerDir := stageCreateMarkerDir(bucketName, namespace, tableName)
	now := time.Now().UTC()

	var latestMarker *stageCreateMarker
	var latestCreatedAt time.Time

	err := s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		stream, err := client.ListEntries(opCtx, &filer_pb.ListEntriesRequest{
			Directory: markerDir,
			Limit:     1024,
		})
		if err != nil {
			if errors.Is(err, filer_pb.ErrNotFound) || strings.Contains(strings.ToLower(err.Error()), "not found") {
				return nil
			}
			return err
		}

		for {
			resp, recvErr := stream.Recv()
			if recvErr == io.EOF {
				return nil
			}
			if recvErr != nil {
				return recvErr
			}
			if resp.Entry == nil || resp.Entry.IsDirectory || len(resp.Entry.Content) == 0 {
				continue
			}

			var marker stageCreateMarker
			if err := json.Unmarshal(resp.Entry.Content, &marker); err != nil {
				continue
			}
			expiresAt, err := time.Parse(time.RFC3339Nano, marker.ExpiresAt)
			if err != nil || !expiresAt.After(now) {
				continue
			}

			createdAt, err := time.Parse(time.RFC3339Nano, marker.CreatedAt)
			if err != nil {
				createdAt = time.Time{}
			}
			if tableUUID != "" && !strings.EqualFold(marker.TableUUID, tableUUID) {
				continue
			}
			if latestMarker == nil || createdAt.After(latestCreatedAt) {
				candidate := marker
				latestMarker = &candidate
				latestCreatedAt = createdAt
			}
		}
	})
	if err != nil {
		return nil, err
	}
	return latestMarker, nil
}

func (s *Server) writeStageCreateMarker(ctx context.Context, bucketName string, namespace []string, tableName string, tableUUID uuid.UUID, location string, stagedMetadataLocation string, stagedAt, holdUntil time.Time) error {
	opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	now := stagedAt.UTC()
	expiresAt := now.Add(stageCreateMarkerTTL)
	if holdUntil.After(expiresAt) {
		expiresAt = holdUntil.UTC()
	}
	marker := stageCreateMarker{
		TableUUID:              tableUUID.String(),
		Location:               location,
		StagedMetadataLocation: stagedMetadataLocation,
		CreatedAt:              now.Format(time.RFC3339Nano),
		ExpiresAt:              expiresAt.Format(time.RFC3339Nano),
	}
	return s.storeStageCreateMarker(opCtx, bucketName, namespace, tableName, marker)
}

func (s *Server) storeStageCreateMarker(ctx context.Context, bucketName string, namespace []string, tableName string, marker stageCreateMarker) error {
	content, err := json.Marshal(marker)
	if err != nil {
		return err
	}

	if err := s.pruneExpiredStageCreateMarkers(ctx, bucketName, namespace, tableName); err != nil {
		return err
	}

	return s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		ensureDir := func(parent, name, errorContext string) error {
			_, lookupErr := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{
				Directory: parent,
				Name:      name,
			})
			if lookupErr == nil {
				return nil
			}
			if lookupErr != filer_pb.ErrNotFound {
				return fmt.Errorf("lookup %s failed: %w", errorContext, lookupErr)
			}

			resp, createErr := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
				Directory: parent,
				OExcl:     true,
				Entry: &filer_pb.Entry{
					Name:        name,
					IsDirectory: true,
					Attributes: &filer_pb.FuseAttributes{
						Mtime:    time.Now().Unix(),
						Crtime:   time.Now().Unix(),
						FileMode: uint32(0755 | os.ModeDir),
					},
				},
			})
			if createErr != nil {
				return fmt.Errorf("failed to create %s: %w", errorContext, createErr)
			}
			if resp.ErrorCode != filer_pb.FilerError_OK && resp.ErrorCode != filer_pb.FilerError_ENTRY_ALREADY_EXISTS {
				return fmt.Errorf("failed to create %s: %s", errorContext, resp.Error)
			}
			return nil
		}

		segments := []string{stageCreateMarkerDirName, stageCreateMarkerNamespaceKey(namespace), tableName}
		currentDir := s3tables.GetTableBucketPath(bucketName)
		for _, segment := range segments {
			if segment == "" {
				continue
			}
			if err := ensureDir(currentDir, segment, "stage-create marker directory"); err != nil {
				return err
			}
			currentDir = path.Join(currentDir, segment)
		}

		entryName := marker.TableUUID + ".json"
		resp, createErr := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
			Directory: currentDir,
			Entry: &filer_pb.Entry{
				Name: entryName,
				Attributes: &filer_pb.FuseAttributes{
					Mtime:    time.Now().Unix(),
					Crtime:   time.Now().Unix(),
					FileMode: uint32(0644),
					FileSize: uint64(len(content)),
				},
				Content: content,
				Extended: map[string][]byte{
					"Mime-Type": []byte("application/json"),
				},
			},
		})
		if createErr != nil {
			return createErr
		}
		if resp.ErrorCode != filer_pb.FilerError_OK {
			if sentinel := filer_pb.FilerErrorToSentinel(resp.ErrorCode); sentinel != nil {
				return fmt.Errorf("create stage marker: %w", sentinel)
			}
			return fmt.Errorf("create stage marker: code=%v %s", resp.ErrorCode, resp.Error)
		}
		return nil
	})
}

// deleteStageCreate removes one stage: its staged metadata and its marker.
func (s *Server) deleteStageCreate(ctx context.Context, bucketName string, namespace []string, tableName string, tableUUID uuid.UUID) error {
	opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	markerDir := stageCreateMarkerDir(bucketName, namespace, tableName)
	return s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return removeStageCreate(opCtx, client, markerDir, tableUUID.String())
	})
}

// holdForCleanup keeps the location at tablePath from being taken until release
// or, when this gateway ends before that, until the marker expires.
func (s *Server) holdForCleanup(ctx context.Context, bucketName, tablePath string) (release func(), err error) {
	namespace, id := []string{cleanupMarkerNamespace}, uuid.New()
	release = func() {
		if err := s.deleteStageCreate(context.WithoutCancel(ctx), bucketName, namespace, cleanupMarkerName, id); err != nil {
			glog.V(1).Infof("Iceberg: release location s3://%s/%s: %v", bucketName, tablePath, err)
		}
	}
	now := time.Now().UTC()
	if err := s.storeStageCreateMarker(ctx, bucketName, namespace, cleanupMarkerName, stageCreateMarker{
		TableUUID: id.String(),
		Location:  fmt.Sprintf("s3://%s/%s", bucketName, tablePath),
		CreatedAt: now.Format(time.RFC3339Nano),
		ExpiresAt: now.Add(cleanupMarkerTTL).Format(time.RFC3339Nano),
	}); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

// removeStageCreate removes the staged metadata of a stage and then its marker,
// without which nothing would find what is left.
func removeStageCreate(ctx context.Context, client filer_pb.SeaweedFilerClient, markerDir, stage string) error {
	for _, name := range []string{stage, stage + ".json"} {
		if err := s3tables.RemoveUnlocked(ctx, client, path.Join(markerDir, name)); err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			return err
		}
	}
	return nil
}

// deleteStageCreateMarkers removes the stages of the table that its record at
// location now covers. Any other stage keeps its location until it expires:
// its credentials are still live.
func (s *Server) deleteStageCreateMarkers(ctx context.Context, bucketName string, namespace []string, tableName, location string) error {
	_, locationPath, err := parseS3Location(location)
	if err != nil {
		return err
	}
	locationPath = path.Clean(locationPath)
	opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	var covered []uuid.UUID
	if err := s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		startFrom := ""
		for {
			stream, err := client.ListEntries(opCtx, &filer_pb.ListEntriesRequest{Directory: stageCreateMarkerDir(bucketName, namespace, tableName), Limit: stageListPageSize, StartFromFileName: startFrom})
			if err != nil {
				if errors.Is(err, filer_pb.ErrNotFound) || strings.Contains(strings.ToLower(err.Error()), "not found") {
					return nil
				}
				return err
			}
			received := 0
			for {
				resp, recvErr := stream.Recv()
				if recvErr == io.EOF {
					break
				}
				if recvErr != nil {
					return recvErr
				}
				if resp.Entry == nil {
					continue
				}
				received++
				startFrom = resp.Entry.Name
				var marker stageCreateMarker
				if resp.Entry.IsDirectory || json.Unmarshal(resp.Entry.Content, &marker) != nil {
					continue
				}
				id, err := uuid.Parse(strings.TrimSuffix(resp.Entry.Name, ".json"))
				if err != nil {
					continue
				}
				if _, markerPath, err := parseS3Location(marker.Location); err == nil {
					if markerPath = path.Clean(markerPath); markerPath == locationPath || strings.HasPrefix(markerPath, locationPath+"/") {
						covered = append(covered, id)
					}
				}
			}
			if received < stageListPageSize {
				return nil
			}
		}
	}); err != nil {
		return err
	}
	for _, id := range covered {
		if err := s.deleteStageCreate(ctx, bucketName, namespace, tableName, id); err != nil {
			return err
		}
	}
	return nil
}

func isStageCreateEnabled() bool {
	value := strings.TrimSpace(strings.ToLower(os.Getenv("ICEBERG_ENABLE_STAGE_CREATE")))
	if value == "" {
		return true
	}
	switch value {
	case "0", "false", "no", "off":
		return false
	default:
		return true
	}
}

// assignedTableUUID returns the UUID a commit's assign-uuid update names.
func assignedTableUUID(updates []json.RawMessage) string {
	for _, raw := range updates {
		var update struct {
			Action string `json:"action"`
			UUID   string `json:"uuid"`
		}
		if json.Unmarshal(raw, &update) == nil && update.Action == "assign-uuid" {
			return update.UUID
		}
	}
	return ""
}

// checkFreshLocation accepts a client-named table location only when no record
// and no live stage but ownStage holds a location at, above or under it and,
// with files set, nothing is stored under it and no table keeps its metadata
// above it. A create checks again once its own stage marker or metadata file
// is written: of two creates racing for overlapping locations, at least one
// sees the other.
func (s *Server) checkFreshLocation(ctx context.Context, bucketName string, namespace []string, tableName, locationPath, location, ownStage string, files bool) *icebergRequestError {
	opCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	stored, held := false, false
	root := path.Join(s3tables.TablesPath, bucketName, locationPath)
	err := s.filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		list := func(dir string, fn func(*filer_pb.Entry) bool) error {
			startFrom := ""
			for {
				stream, err := client.ListEntries(opCtx, &filer_pb.ListEntriesRequest{Directory: dir, Limit: stageListPageSize, StartFromFileName: startFrom})
				if err != nil {
					if errors.Is(err, filer_pb.ErrNotFound) || strings.Contains(strings.ToLower(err.Error()), "not found") {
						return nil
					}
					return err
				}
				received := 0
				for {
					resp, recvErr := stream.Recv()
					if recvErr == io.EOF {
						break
					}
					if recvErr != nil {
						return recvErr
					}
					if resp.Entry == nil {
						continue
					}
					received++
					startFrom = resp.Entry.Name
					if !fn(resp.Entry) {
						return nil
					}
				}
				if received < stageListPageSize {
					return nil
				}
			}
		}
		if files {
			if err := list(root, func(*filer_pb.Entry) bool {
				stored = true
				return false
			}); err != nil || stored {
				return err
			}
			for dir := path.Dir(locationPath); strings.HasPrefix(dir, flattenNamespacePath(namespace)+"/"); dir = path.Dir(dir) {
				if _, err := filer_pb.LookupEntry(opCtx, client, &filer_pb.LookupDirectoryEntryRequest{
					Directory: path.Join(s3tables.TablesPath, bucketName, dir),
					Name:      "metadata",
				}); err == nil {
					stored = true
					return nil
				} else if !errors.Is(err, filer_pb.ErrNotFound) {
					return err
				}
			}
		}
		roots, err := s3tables.CatalogRecordRoots(opCtx, client, bucketName)
		if err != nil {
			return err
		}
		self := ""
		if ownStage != "" {
			self = path.Join(stageCreateMarkerDir(bucketName, namespace, tableName), ownStage+".json")
		}
		held = s3tables.RootClaimed(roots, self, root)
		return nil
	})
	if err != nil {
		return &icebergRequestError{http.StatusInternalServerError, "InternalServerError", "Failed to check table location: " + err.Error()}
	}
	if held {
		return &icebergRequestError{http.StatusConflict, "CommitFailedException", s3tables.ErrLocationInUse.Error()}
	}
	if stored {
		return &icebergRequestError{http.StatusBadRequest, "BadRequestException", fmt.Sprintf("table location %s is not empty", location)}
	}
	return nil
}
