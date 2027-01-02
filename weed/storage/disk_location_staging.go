package storage

import (
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// staleStagingFileAge spares a staging file that another process sharing the
// directory, such as weed fix, may still be writing. The sweep runs only when
// the store starts, before the server takes requests, so none of its own
// copies, rebuilds or rewrites is in flight.
const staleStagingFileAge = time.Hour

var stagingFileSuffixes = []string{".copying", ".rebuilding", ".tmp"}

// stagingFileTarget returns the volume file a staging file was written for,
// or "" when name is not a staging file the sweep may remove.
func stagingFileTarget(name string) string {
	// .ecj.compact.tmp is replayed when its EC volume loads.
	if strings.HasSuffix(name, ".compact.tmp") {
		return ""
	}
	target := ""
	for _, suffix := range stagingFileSuffixes {
		if strings.HasSuffix(name, suffix) {
			target = strings.TrimSuffix(name, suffix)
			break
		}
	}
	if target == "" {
		i := strings.LastIndex(name, ".tmp.")
		if i <= 0 {
			return ""
		}
		for _, part := range strings.Split(name[i+len(".tmp."):], ".") {
			if !isAllDigits(part) {
				return ""
			}
		}
		target = name[:i]
	}
	target = strings.TrimSuffix(target, ".mirror")
	if ext := filepath.Ext(target); len(ext) > 1 && isAllDigits(ext[1:]) {
		target = strings.TrimSuffix(target, ext)
	}
	ext := filepath.Ext(target)
	if len(ext) <= 1 {
		return ""
	}
	if _, _, err := parseCollectionVolumeId(strings.TrimSuffix(target, ext)); err != nil {
		return ""
	}
	return target
}

func isAllDigits(s string) bool {
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return s != ""
}

// removeStaleStagingFiles deletes the staging files that a crash or a failed
// write left beside the volume files. The loader never opens them, so nothing
// else would.
func (l *DiskLocation) removeStaleStagingFiles() {
	dirs := []string{l.Directory}
	if l.IdxDirectory != l.Directory {
		dirs = append(dirs, l.IdxDirectory)
	}
	for _, dir := range dirs {
		stale := stagedCopies(filepath.Join(dir, "copying"))
		if err := eachDirEntry(dir, func(entry os.DirEntry) bool {
			if entry.IsDir() || stagingFileTarget(entry.Name()) == "" {
				return true
			}
			info, err := entry.Info()
			if err != nil || time.Since(info.ModTime()) <= staleStagingFileAge {
				return true
			}
			stale = append(stale, filepath.Join(dir, entry.Name()))
			return true
		}); err != nil {
			glog.Warningf("scan %s for stale staging files: %v", dir, err)
		}
		for _, p := range stale {
			if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
				glog.Warningf("remove stale staging file %s: %v", p, err)
			} else if err == nil {
				glog.Warningf("removed stale staging file %s", p)
			}
		}
	}
}

// stagedCopies lists what a VolumeCopy that was cut off had received. Only the
// volume server writes there, so their age does not matter. A replaced_ file is
// left alone: it can be the only copy of a file the copy moved aside.
func stagedCopies(copyingDir string) (staged []string) {
	if err := eachDirEntry(copyingDir, func(entry os.DirEntry) bool {
		name := entry.Name()
		ext := filepath.Ext(name)
		if strings.HasPrefix(name, "replaced_") || ext != ".dat" && ext != ".idx" && ext != ".vif" {
			return true
		}
		if _, _, err := parseCollectionVolumeId(strings.TrimSuffix(name, ext)); err == nil {
			staged = append(staged, filepath.Join(copyingDir, name))
		}
		return true
	}); err != nil && !os.IsNotExist(err) {
		glog.Warningf("scan %s for copies that were cut off: %v", copyingDir, err)
	}
	return staged
}
