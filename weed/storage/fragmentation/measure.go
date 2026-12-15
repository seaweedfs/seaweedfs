package fragmentation

import (
	"os"

	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

// Measure maps every live needle in idxPath onto the extents of datPath. A
// needle the extents do not cover, as when a compaction swaps the files
// mid-scan, is counted as Unmapped.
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
	merged := Merge(extents)
	r := &Report{Extents: len(extents), Pieces: len(merged)}
	err = nm.AscendingVisit(func(nv needle_map.NeedleValue) error {
		r.Add(merged, nv.Offset.ToActualOffset(), needle.GetActualSize(nv.Size, sb.Version))
		return nil
	})
	return r, err
}
