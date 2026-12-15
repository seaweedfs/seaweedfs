package fragmentation

import (
	"errors"
	"sort"
)

// LargeNeedleSize is the size above which a needle's breaks are reported.
const LargeNeedleSize = 1 << 20

var ErrUnsupported = errors.New("FIEMAP is not supported on this platform or filesystem")

// Extent maps a logical byte range of a file onto the disk.
type Extent struct {
	Logical  int64
	Physical int64
	Length   int64
}

// Merge joins consecutive extents that are contiguous both in the file and on disk.
func Merge(extents []Extent) []Extent {
	var out []Extent
	for _, e := range extents {
		if n := len(out); n > 0 {
			last := &out[n-1]
			if last.Logical+last.Length == e.Logical && last.Physical+last.Length == e.Physical {
				last.Length += e.Length
				continue
			}
		}
		out = append(out, e)
	}
	return out
}

// Pieces counts the merged extents that overlap [off, off+size). A range
// that no extent covers, such as a hole, counts as zero pieces.
func Pieces(merged []Extent, off, size int64) int {
	end := off + size
	i := sort.Search(len(merged), func(i int) bool {
		return merged[i].Logical+merged[i].Length > off
	})
	n := 0
	for ; i < len(merged) && merged[i].Logical < end; i++ {
		n++
	}
	return n
}

type Report struct {
	Extents         int
	Pieces          int
	LiveNeedles     int64
	LiveBytes       int64
	LargeNeedles    int64
	LargeBytes      int64
	FragmentedLarge int64
	LargeBreaks     int64
	MaxBreaks       int
}

func (r *Report) Add(merged []Extent, off, size int64) {
	r.LiveNeedles++
	r.LiveBytes += size
	if size <= LargeNeedleSize {
		return
	}
	r.LargeNeedles++
	r.LargeBytes += size
	breaks := Pieces(merged, off, size) - 1
	if breaks <= 0 {
		return
	}
	r.FragmentedLarge++
	r.LargeBreaks += int64(breaks)
	r.MaxBreaks = max(r.MaxBreaks, breaks)
}

func (r *Report) FragmentedShare() float64 {
	if r.LargeNeedles == 0 {
		return 0
	}
	return float64(r.FragmentedLarge) / float64(r.LargeNeedles)
}

func (r *Report) MeanBreaks() float64 {
	if r.LargeNeedles == 0 {
		return 0
	}
	return float64(r.LargeBreaks) / float64(r.LargeNeedles)
}
