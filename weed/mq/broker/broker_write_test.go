package broker

import "testing"

func TestOffsetRangeIncludesFirstWindow(t *testing.T) {
	for _, tc := range []struct {
		args     []int64
		min, max int64
		ok       bool
	}{
		{nil, 0, 0, false},
		{[]int64{0, 199}, 0, 199, true},
		{[]int64{0, 0}, 0, 0, true},
		{[]int64{200, 399}, 200, 399, true},
		{[]int64{5, 3}, 5, 3, false},
		{[]int64{-1, 3}, -1, 3, false},
	} {
		min, max, ok := offsetRange(tc.args)
		if min != tc.min || max != tc.max || ok != tc.ok {
			t.Errorf("offsetRange(%v) = %d, %d, %v; want %d, %d, %v", tc.args, min, max, ok, tc.min, tc.max, tc.ok)
		}
	}
}
