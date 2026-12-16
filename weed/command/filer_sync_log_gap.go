package command

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/treewalk"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
)

const metadataLogGapProbeLimit = 1024

// entryChangedBefore is a synced child of dir whose last change is older than
// t, so a replay of the log from t never writes it.
func entryChangedBefore(ctx context.Context, client filer_pb.SeaweedFilerClient, dir string, excludePaths []string, t time.Time) (*filer_pb.Entry, error) {
	var found *filer_pb.Entry
	err := filer_pb.SeaweedList(ctx, client, dir, "", func(entry *filer_pb.Entry, isLast bool) error {
		if found != nil || isNotSynced(string(util.NewFullPath(dir, entry.Name)), excludePaths) {
			return nil
		}
		if entryLastChange(entry).Before(t) {
			found = entry
		}
		return nil
	}, "", false, metadataLogGapProbeLimit)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, nil
	}
	return found, err
}

func entryLastChange(entry *filer_pb.Entry) time.Time {
	if entry.CommitTsNs > 0 {
		return time.Unix(0, entry.CommitTsNs)
	}
	return time.Unix(entry.GetAttributes().GetMtime(), 0)
}

func isNotSynced(p string, excludePaths []string) bool {
	return util.IsEqualOrUnder(p, filer.SystemLogDir) || strings.HasPrefix(filer.SystemLogDir, p+"/") ||
		isSyncCursor(util.FullPath(p)) || isMultipartUploadDir(p+"/") || matchesExcludePath(p, excludePaths)
}

func keepsLogDays(ctx context.Context, client filer_pb.SeaweedFilerClient) (bool, error) {
	kept := false
	err := filer_pb.SeaweedList(ctx, client, filer.SystemLogDir, "", func(entry *filer_pb.Entry, isLast bool) error {
		if _, parseErr := time.Parse("2006-01-02", entry.Name); parseErr == nil && entry.IsDirectory {
			kept = true
		}
		return nil
	}, "", false, math.MaxInt32)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return false, nil
	}
	return kept, err
}

// metadataLogGap describes what a sync starting at offsetTsNs cannot replay
// because the source no longer keeps the metadata log for it, or "".
func metadataLogGap(ctx context.Context, client filer_pb.SeaweedFilerClient, sourcePath string, excludePaths []string, offsetTsNs int64) (string, error) {
	logStartTsNs, err := treewalk.LogStartTsNs(ctx, client)
	if err != nil {
		return "", err
	}
	if logStartTsNs == 0 {
		if kept, err := keepsLogDays(ctx, client); err != nil || !kept {
			return "", err
		}
		// every file the kept days held has expired
		logStartTsNs = time.Now().UnixNano()
	}
	logStart := time.Unix(0, logStartTsNs)
	if offsetTsNs > 0 {
		if logStartTsNs <= offsetTsNs {
			return "", nil
		}
		return "its metadata log starts at " + logStart.UTC().Format(time.RFC3339) + ", after the saved sync position " + time.Unix(0, offsetTsNs).UTC().Format(time.RFC3339) + "; changes made in between, if any, were purged and are not replicated", nil
	}
	entry, err := entryChangedBefore(ctx, client, sourcePath, excludePaths, logStart)
	if err != nil || entry == nil {
		return "", err
	}
	return "there is no saved sync position, so the sync replays its metadata log from its oldest file at " + logStart.UTC().Format(time.RFC3339) + ", but " + string(util.NewFullPath(sourcePath, entry.Name)) + " was last changed at " + entryLastChange(entry).UTC().Format(time.RFC3339) + "; entries not changed since the log was purged are not copied, so seed the target with the existing data first", nil
}

func warnMetadataLogGap(sourceGrpcDialOption grpc.DialOption, sourceFiler pb.ServerAddress, sourceTokenSource security.FilerTokenSource, sourcePath string, excludePaths []string, targetFiler pb.ServerAddress, offsetTsNs int64) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var gap string
	err := pb.WithGrpcFilerClient(false, 0, sourceFiler, sourceGrpcDialOption, sourceTokenSource, func(client filer_pb.SeaweedFilerClient) (err error) {
		gap, err = metadataLogGap(ctx, client, sourcePath, excludePaths, offsetTsNs)
		return err
	})
	if err != nil {
		glog.V(1).Infof("check the metadata log of %s: %v", sourceFiler, err)
		return
	}
	if gap != "" {
		glog.Warningf("sync %s%s => %s may be incomplete: on %s, %s", sourceFiler, sourcePath, targetFiler, sourceFiler, gap)
	}
}
