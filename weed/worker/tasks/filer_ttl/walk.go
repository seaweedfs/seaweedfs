package filer_ttl

import (
	"context"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const walkPageSize = 1024

// walkLocationPrefix lists every entry under a filer.conf location prefix and
// passes each live one to each. Listing is what removes expired rows: the
// filer drops each expired entry it meets and deletes the directories that
// leaves empty.
func walkLocationPrefix(ctx context.Context, client filer_pb.SeaweedFilerClient, locationPrefix string, stats *runStats, each func(dir util.FullPath, entry *filer_pb.Entry)) error {
	root, namePrefix := util.FullPath(locationPrefix), ""
	if !strings.HasSuffix(locationPrefix, "/") {
		dir, name := root.DirAndName()
		root, namePrefix = util.FullPath(dir), name
	}
	return walkDirectory(filer_pb.WithChunksOmitted(ctx), client, root, namePrefix, stats, each)
}

func walkDirectory(ctx context.Context, client filer_pb.SeaweedFilerClient, dir util.FullPath, namePrefix string, stats *runStats, each func(dir util.FullPath, entry *filer_pb.Entry)) error {
	stats.directories++
	startFrom := ""
	for {
		var subDirs []util.FullPath
		listed := 0
		err := filer_pb.SeaweedList(ctx, client, string(dir), namePrefix, func(entry *filer_pb.Entry, isLast bool) error {
			listed++
			startFrom = entry.Name
			stats.entries++
			if entry.IsDirectory {
				subDirs = append(subDirs, dir.Child(entry.Name))
			} else {
				each(dir, entry)
			}
			return nil
		}, startFrom, false, walkPageSize)
		if err != nil {
			return err
		}
		for _, subDir := range subDirs {
			if err := walkDirectory(ctx, client, subDir, "", stats, each); err != nil {
				return err
			}
		}
		if listed < walkPageSize {
			return nil
		}
	}
}
