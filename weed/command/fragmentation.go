package command

import (
	"fmt"
	"path/filepath"
	"strconv"

	"github.com/seaweedfs/seaweedfs/weed/storage/fragmentation"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func init() {
	cmdFragmentation.Run = runFragmentation // break init cycle
}

var cmdFragmentation = &Command{
	UsageLine: "fragmentation -dir=/tmp -volumeId=234",
	Short:     "report how fragmented a volume's .dat file is on disk",
	Long: `Fragmentation maps each live needle in the .idx onto the physical extents of the .dat file and
  reports how many needles larger than 1 MiB are split across separate places on disk, and by how many
  breaks. On a hard disk each break inside a needle costs a seek when the needle is read.

  It only reads the files, so the volume server can keep running. Linux only (FIEMAP).
  `,
}

var (
	fragmentationDir        = cmdFragmentation.Flag.String("dir", ".", "data directory of the volume files")
	fragmentationIdxDir     = cmdFragmentation.Flag.String("dir.idx", "", "directory of the .idx file, if not -dir")
	fragmentationCollection = cmdFragmentation.Flag.String("collection", "", "volume collection name")
	fragmentationVolumeId   = cmdFragmentation.Flag.Int("volumeId", -1, "a volume id. The volume .dat and .idx files should already exist in the dir.")
)

func runFragmentation(cmd *Command, args []string) bool {
	if *fragmentationVolumeId == -1 {
		return false
	}
	base := strconv.Itoa(*fragmentationVolumeId)
	if *fragmentationCollection != "" {
		base = *fragmentationCollection + "_" + base
	}
	dir := util.ResolvePath(*fragmentationDir)
	idxDir := dir
	if *fragmentationIdxDir != "" {
		idxDir = util.ResolvePath(*fragmentationIdxDir)
	}
	datPath := filepath.Join(dir, base+".dat")
	r, err := fragmentation.Measure(datPath, filepath.Join(idxDir, base+".idx"))
	if err != nil {
		fmt.Printf("%s: %v\n", datPath, err)
		SetCommandExitStatus(1)
		return true
	}
	fmt.Printf("file:                  %s\n", datPath)
	fmt.Printf("extents:               %d (%d after joining physically adjacent ones)\n", r.Extents, r.Pieces)
	fmt.Printf("live needles:          %d, %s\n", r.LiveNeedles, util.BytesToHumanReadable(uint64(r.LiveBytes)))
	fmt.Printf("needles > 1 MiB:       %d, %s\n", r.LargeNeedles, util.BytesToHumanReadable(uint64(r.LargeBytes)))
	fmt.Printf("  split on disk:       %d (%.2f%%)\n", r.FragmentedLarge, 100*r.FragmentedShare())
	fmt.Printf("  breaks per needle:   mean %.3f, max %d\n", r.MeanBreaks(), r.MaxBreaks)
	if r.Unmapped > 0 {
		fmt.Printf("not on disk:           %d needles in the .idx past the .dat extents; the volume changed during the scan\n", r.Unmapped)
		SetCommandExitStatus(1)
	}
	return true
}
