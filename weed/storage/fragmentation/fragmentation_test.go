package fragmentation

import (
	"reflect"
	"testing"
)

const mib = 1 << 20

func TestMerge(t *testing.T) {
	got := Merge([]Extent{
		{Logical: 0, Physical: 100 * mib, Length: 4 * mib},
		{Logical: 4 * mib, Physical: 104 * mib, Length: 4 * mib},
		{Logical: 8 * mib, Physical: 500 * mib, Length: 4 * mib},
		{Logical: 16 * mib, Physical: 504 * mib, Length: 4 * mib},
	})
	want := []Extent{
		{Logical: 0, Physical: 100 * mib, Length: 8 * mib},
		{Logical: 8 * mib, Physical: 500 * mib, Length: 4 * mib},
		{Logical: 16 * mib, Physical: 504 * mib, Length: 4 * mib},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Merge = %+v, want %+v", got, want)
	}
	if Merge(nil) != nil {
		t.Fatal("Merge(nil) should be nil")
	}
}

func TestPieces(t *testing.T) {
	merged := []Extent{
		{Logical: 0, Physical: 100 * mib, Length: 8 * mib},
		{Logical: 8 * mib, Physical: 500 * mib, Length: 4 * mib},
		{Logical: 12 * mib, Physical: 900 * mib, Length: 4 * mib},
	}
	for _, c := range []struct {
		name      string
		off, size int64
		want      int
		covered   bool
	}{
		{"inside", 1 * mib, 2 * mib, 1, true},
		{"ends at a break", 6 * mib, 2 * mib, 1, true},
		{"straddles one break", 7 * mib, 2 * mib, 2, true},
		{"straddles two breaks", 7 * mib, 6 * mib, 3, true},
		{"starts at a break", 8 * mib, 4 * mib, 1, true},
		{"runs past the end", 15 * mib, 2 * mib, 1, false},
		{"past the end", 20 * mib, mib, 0, false},
	} {
		got, covered := Pieces(merged, c.off, c.size)
		if got != c.want || covered != c.covered {
			t.Errorf("%s: Pieces(%d, %d) = %d, %v, want %d, %v", c.name, c.off, c.size, got, covered, c.want, c.covered)
		}
	}
}

func TestReport(t *testing.T) {
	merged := []Extent{
		{Logical: 0, Physical: 0, Length: 8 * mib},
		{Logical: 8 * mib, Physical: 64 * mib, Length: 8 * mib},
		{Logical: 16 * mib, Physical: 128 * mib, Length: 8 * mib},
	}
	var r Report
	r.Add(merged, 7*mib+mib/2, mib)
	r.Add(merged, 0, 2*mib)
	r.Add(merged, 6*mib, 4*mib)
	r.Add(merged, 6*mib, 12*mib)
	r.Add(merged, 23*mib, 2*mib)
	if r.LiveNeedles != 4 || r.LiveBytes != 19*mib || r.Unmapped != 1 {
		t.Fatalf("live = %d/%d, unmapped %d", r.LiveNeedles, r.LiveBytes, r.Unmapped)
	}
	if r.LargeNeedles != 3 || r.FragmentedLarge != 2 || r.LargeBreaks != 3 || r.MaxBreaks != 2 {
		t.Fatalf("report = %+v", r)
	}
	if r.MeanBreaks() != 1 || r.FragmentedShare() != 2.0/3 {
		t.Fatalf("mean %v share %v", r.MeanBreaks(), r.FragmentedShare())
	}
}
