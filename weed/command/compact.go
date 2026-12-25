package command

import (
	"os"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func init() {
	cmdCompact.Run = runCompact // break init cycle
}

var cmdCompact = &Command{
	UsageLine: "compact -dir=/tmp -volumeId=234",
	Short:     "run weed tool compact on volume file",
	Long: `Force an compaction to remove deleted files from volume files.
  The compacted .dat file is stored as .cpd file.
  The compacted .idx file is stored as .cpx file.

  Supports two compaction methods:
    * data:  compacts based on the .dat file, works if .idx file is corrupted.
    * index: compacts based on the .idx file, works if deletion happened but not written to .dat files.

  `,
}

var (
	compactVolumePath        = cmdCompact.Flag.String("dir", ".", "data directory to store files")
	compactVolumeCollection  = cmdCompact.Flag.String("collection", "", "volume collection name")
	compactVolumeId          = cmdCompact.Flag.Int("volumeId", -1, "a volume id. The volume should already exist in the dir.")
	compactMethod            = cmdCompact.Flag.String("method", "data", "option to choose which compact method (data/index)")
	compactVolumePreallocate = cmdCompact.Flag.Int64("preallocateMB", 0, "preallocate volume disk space")
)

func runCompact(cmd *Command, args []string) bool {

	if *compactVolumeId == -1 {
		return false
	}

	*compactVolumePath = util.ResolvePath(*compactVolumePath)
	preallocateBytes := *compactVolumePreallocate * (1 << 20)

	vid := needle.VolumeId(*compactVolumeId)
	// NewVolume creates a missing .dat
	datFile := storage.VolumeFileName(*compactVolumePath, *compactVolumeCollection, int(vid)) + ".dat"
	if !util.FileExists(datFile) {
		glog.Errorf("Load Volume [ERROR] volume data file %s does not exist", datFile)
		SetCommandExitStatus(1)
		return true
	}
	v, err := storage.NewVolume(*compactVolumePath, *compactVolumePath, *compactVolumeCollection, vid, storage.NeedleMapInMemory, nil, nil, preallocateBytes, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		glog.Fatalf("Load Volume [ERROR] %s\n", err)
	}

	opts := &storage.CompactOptions{
		PreallocateBytes:  preallocateBytes,
		MaxBytesPerSecond: 0, // unlimited
	}
	switch strings.ToLower(*compactMethod) {
	case "data":
		err = v.CompactByVolumeData(opts)
	case "index":
		err = v.CompactByIndex(opts)
	default:
		glog.Fatalf("unsupported compaction method %q", *compactMethod)
	}
	if err != nil {
		v.Close()
		for _, ext := range []string{".cpd", ".cpx"} {
			if rmErr := os.Remove(v.FileName(ext)); rmErr != nil && !os.IsNotExist(rmErr) {
				glog.Errorf("remove %s: %v", v.FileName(ext), rmErr)
			}
		}
		glog.Errorf("Compact Volume [ERROR] %s", err)
		SetCommandExitStatus(1)
	}

	return true
}
