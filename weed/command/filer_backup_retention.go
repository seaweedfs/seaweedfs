package command

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink/filersink"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink/localsink"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	incrementalBackupDateLayout        = "2006-01-02"
	incrementalBackupRetentionInterval = 24 * time.Hour
)

var incrementalBackupRetentionOnce sync.Once

// startIncrementalBackupRetention runs the retention cleanup once right away and
// then once every day. doFilerBackup is re-entered by the retry loop, so the
// goroutine is started only once per process.
func startIncrementalBackupRetention(dataSink sink.ReplicationSink, targetPath string, retentionDays int) {
	incrementalBackupRetentionOnce.Do(func() {
		go func() {
			for {
				purgeExpiredIncrementalBackups(dataSink, targetPath, retentionDays, time.Now())
				time.Sleep(incrementalBackupRetentionInterval)
			}
		}()
	})
}

// purgeExpiredIncrementalBackups removes incremental backup date directories
// (named YYYY-MM-DD after the file modification date) that are older than the
// retention window.
//
// retentionDays = N keeps the N most recent days including today: a directory
// dated D is expired when D <= today - N days. With N = 20 and today
// 2026-12-16, 2026-11-26 and everything before it is removed, and
// 2026-11-27 .. 2026-12-16 (20 days) are kept. This matches the day the old
// code aimed at (it deleted the directory dated exactly N days ago), but it
// removes every expired directory, not just that single one, so directories
// left behind by restarts, downtime or earlier failed cleanups are caught up.
func purgeExpiredIncrementalBackups(dataSink sink.ReplicationSink, targetPath string, retentionDays int, now time.Time) {
	if retentionDays <= 0 {
		return
	}
	cutoff := now.AddDate(0, 0, -retentionDays).Format(incrementalBackupDateLayout)

	switch s := dataSink.(type) {
	case *localsink.LocalSink, *localsink.LocalIncSink:
		purgeExpiredLocalDateDirs(targetPath, cutoff)
		return
	case *filersink.FilerSink:
		purgeExpiredFilerDateDirs(s, targetPath, cutoff)
		return
	}

	// Other sinks cannot be listed through the ReplicationSink interface, so
	// only the directory that expires today is removed, as before. Unlike
	// before, the key is the date directory itself instead of targetPath
	// joined twice.
	key := util.Join(targetPath, cutoff)
	if err := dataSink.DeleteEntry(key, true, true, nil); err != nil {
		glog.Warningf("incremental backup delete directory %s: %v", key, err)
		return
	}
	glog.V(0).Infof("incremental backup delete directory:%s", key)
}

// purgeExpiredLocalDateDirs removes every date directory in dir whose name is a
// YYYY-MM-DD date on or before cutoff. Entries that are not directories or not
// dates are left alone.
func purgeExpiredLocalDateDirs(dir, cutoff string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if !os.IsNotExist(err) {
			glog.Warningf("incremental backup retention: list %s: %v", dir, err)
		}
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() || !isExpiredDateDir(name, cutoff) {
			continue
		}
		path := filepath.Join(dir, name)
		// A date directory holds the backed-up files, so it must be removed
		// recursively; os.Remove fails on a non-empty directory.
		if err := os.RemoveAll(path); err != nil {
			glog.Warningf("incremental backup retention: remove %s: %v", path, err)
			continue
		}
		glog.V(0).Infof("incremental backup delete directory:%s", path)
	}
}

// purgeExpiredFilerDateDirs lists dir on the target filer and removes every
// expired date directory. Unlike a replicated delete, a failed child keeps its
// date directory for the next pass, and lock marks are honored.
func purgeExpiredFilerDateDirs(client filer_pb.FilerClient, dir, cutoff string) {
	var expired []string
	err := filer_pb.ReadDirAllEntries(context.Background(), client, util.FullPath(dir), "", func(entry *filer_pb.Entry, isLast bool) error {
		if entry.IsDirectory && isExpiredDateDir(entry.Name, cutoff) {
			expired = append(expired, entry.Name)
		}
		return nil
	})
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		glog.Warningf("incremental backup retention: list %s: %v", dir, err)
		return
	}
	for _, name := range expired {
		key := util.Join(dir, name)
		if err := filer_pb.Remove(context.Background(), client, dir, name, true, true, false, false, nil); err != nil {
			glog.Warningf("incremental backup retention: remove %s: %v", key, err)
			continue
		}
		glog.V(0).Infof("incremental backup delete directory:%s", key)
	}
}

func isExpiredDateDir(name, cutoff string) bool {
	if name > cutoff {
		return false
	}
	_, err := time.Parse(incrementalBackupDateLayout, name)
	return err == nil
}
