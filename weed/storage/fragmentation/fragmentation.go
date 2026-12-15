package fragmentation

import (
	"errors"
	"sort"
)

// LargeNeedleSize is the size above which a needle's breaks are reported.
const LargeNeedleSize = 1 << 20

var (
	ErrUnsupported = errors.New("FIEMAP is not supported on this platform or filesystem")
	ErrEncoded     = errors.New("the .dat has compressed or encoded extents, whose physical size FIEMAP does not report")
)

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

// Pieces counts the merged extents that overlap [off, off+size), and whether
// they reach both ends of it.
func Pieces(merged []Extent, off, size int64) (n int, covered bool) {
	end := off + size
	i := sort.Search(len(merged), func(i int) bool {
		return merged[i].Logical+merged[i].Length > off
	})
	first := i
	for ; i < len(merged) && merged[i].Logical < end; i++ {
		n++
	}
	if n == 0 {
		return 0, false
	}
	last := merged[i-1]
	return n, merged[first].Logical <= off && last.Logical+last.Length >= end
}

type Report struct {
	Extents         int
	Pieces          int
	Unmapped        int64
	LiveNeedles     int64
	LiveBytes       int64
	LargeNeedles    int64
	LargeBytes      int64
	FragmentedLarge int64
	LargeBreaks     int64
	MaxBreaks       int
}

// Add counts a needle; one the extents do not cover counts as Unmapped only.
func (r *Report) Add(merged []Extent, off, size int64) {
	pieces, covered := Pieces(merged, off, size)
	if !covered {
		r.Unmapped++
		return
	}
	r.LiveNeedles++
	r.LiveBytes += size
	if size <= LargeNeedleSize {
		return
	}
	r.LargeNeedles++
	r.LargeBytes += size
	breaks := pieces - 1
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
