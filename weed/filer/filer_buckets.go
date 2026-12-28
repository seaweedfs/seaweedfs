package filer

import (
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func (f *Filer) IsBucket(entry *Entry) bool {
	if !entry.IsDirectory() {
		return false
	}
	parent, dirName := entry.FullPath.DirAndName()
	if parent != f.DirBucketsPath {
		return false
	}
	if strings.HasPrefix(dirName, ".") {
		return false
	}

	return true

}

func (f *Filer) BucketOwner(path util.FullPath) (owner pb.ServerAddress, leased bool) {
	if f.FindBucketOwner == nil {
		return "", false
	}
	return f.FindBucketOwner(path)
}
