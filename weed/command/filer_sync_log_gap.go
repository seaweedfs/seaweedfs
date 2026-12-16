package command

import (
	"context"
	"errors"
	"math"
	"slices"
	"sort"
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

func logDays(ctx context.Context, client filer_pb.SeaweedFilerClient) ([]string, error) {
	var days []string
	err := filer_pb.SeaweedList(ctx, client, filer.SystemLogDir, "", func(entry *filer_pb.Entry, isLast bool) error {
		if _, parseErr := time.Parse("2006-01-02", entry.Name); parseErr == nil && entry.IsDirectory {
			days = append(days, entry.Name)
		}
		return nil
	}, "", false, math.MaxInt32)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, nil
	}
	sort.Strings(days)
	return days, err
}

// expiredLogSpan is the first span after offsetTsNs whose log files may have
// expired while older ones are kept, as a path TTL that shrinks or newly
// applies leaves: the TTL of a later file has run out since the file before
// it in the same filer's log was created. A filer's first file follows every
// file before it, since each filer process starts a new log.
func expiredLogSpan(ctx context.Context, client filer_pb.SeaweedFilerClient, days []string, offsetTsNs int64, now time.Time) (from, to time.Time, ttl time.Duration, err error) {
	offset := time.Unix(0, offsetTsNs)
	latest := offset
	kept := map[string]time.Time{}
	firstDay := offset.UTC().AddDate(0, 0, -1).Format("2006-01-02")
	for _, day := range days {
		if day < firstDay {
			continue
		}
		var files []*filer_pb.Entry
		err = filer_pb.SeaweedList(ctx, client, filer.SystemLogDir+"/"+day, "", func(entry *filer_pb.Entry, isLast bool) error {
			if !entry.IsDirectory && len(entry.Name) >= 5 {
				files = append(files, entry)
			}
			return nil
		}, "", false, math.MaxInt32)
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			return
		}
		slices.SortFunc(files, func(a, b *filer_pb.Entry) int { return strings.Compare(a.Name, b.Name) })
		for _, file := range files {
			started, parseErr := time.Parse("2006-01-02-15-04", day+"-"+file.Name[:5])
			if parseErr != nil {
				continue
			}
			filerLog := file.Name[5:]
			filerKept, seen := kept[filerLog]
			if !seen {
				filerKept = latest
			}
			ttl = time.Duration(file.GetAttributes().GetTtlSec()) * time.Second
			if ttl > 0 && started.After(offset) && filerKept.Before(now.Add(-ttl)) {
				return filerKept, now.Add(-ttl), ttl, nil
			}
			crtime := time.Unix(file.GetAttributes().GetCrtime(), 0)
			if crtime.After(filerKept) {
				filerKept = crtime
			}
			kept[filerLog] = filerKept
			if crtime.After(latest) {
				latest = crtime
			}
		}
	}
	return time.Time{}, time.Time{}, 0, nil
}

// metadataLogGap describes what a sync starting at offsetTsNs cannot replay
// because the source no longer keeps the metadata log for it, or "".
func metadataLogGap(ctx context.Context, client filer_pb.SeaweedFilerClient, sourcePath string, excludePaths []string, offsetTsNs int64) (string, error) {
	now := time.Now()
	logStartTsNs, err := treewalk.LogStartTsNs(ctx, client)
	if err != nil {
		return "", err
	}
	var days []string
	if logStartTsNs == 0 || offsetTsNs > 0 {
		if days, err = logDays(ctx, client); err != nil || len(days) == 0 {
			return "", err
		}
	}
	if logStartTsNs == 0 {
		// every file the kept days held has expired
		logStartTsNs = now.UnixNano()
	}
	logStart := time.Unix(0, logStartTsNs)
	if offsetTsNs > 0 {
		if logStartTsNs <= offsetTsNs {
			from, to, ttl, err := expiredLogSpan(ctx, client, days, offsetTsNs, now)
			if err != nil || ttl == 0 {
				return "", err
			}
			return "files in its metadata log expire after " + ttl.String() + " while older ones are kept, so changes made between " + from.UTC().Format(time.RFC3339) + " and " + to.UTC().Format(time.RFC3339) + ", if any, may have expired and are not replicated", nil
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
