package fragmentation

import (
	"fmt"
	"os"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Measure maps every live needle in idxPath onto the extents of datPath. A
// needle the extents do not cover is counted as Unmapped.
func Measure(datPath, idxPath string) (*Report, error) {
	dat, err := os.Open(datPath)
	if err != nil {
		return nil, err
	}
	defer dat.Close()
	sb, err := super_block.ReadSuperBlock(backend.NewDiskFile(dat))
	if err != nil {
		return nil, err
	}
	idx, err := os.Open(idxPath)
	if err != nil {
		return nil, err
	}
	defer idx.Close()
	nm := needle_map.NewMemDb()
	defer nm.Close()
	if err := nm.LoadFromReaderAt(idx); err != nil {
		return nil, err
	}
	// After the .idx, so every needle it lists is already in the .dat.
	extents, err := FileExtents(dat)
	if err != nil {
		return nil, err
	}
	// The marker first: a compaction writes it before renaming .cpd over the
	// .dat and clears it only after renaming .cpx over the .idx.
	if util.FileExists(strings.TrimSuffix(datPath, ".dat")+".cpc") || replaced(dat) || replaced(idx) {
		return nil, fmt.Errorf("%s or %s was replaced during the scan, as by a compaction; run again", datPath, idxPath)
	}
	merged := Merge(extents)
	r := &Report{Extents: len(extents), Pieces: len(merged)}
	err = nm.AscendingVisit(func(nv needle_map.NeedleValue) error {
		r.Add(merged, nv.Offset.ToActualOffset(), needle.GetActualSize(nv.Size, sb.Version))
		return nil
	})
	return r, err
}

// replaced reports whether f's path no longer names the file f has open.
func replaced(f *os.File) bool {
	opened, err := f.Stat()
	if err != nil {
		return true
	}
	current, err := os.Stat(f.Name())
	return err != nil || !os.SameFile(opened, current)
}
