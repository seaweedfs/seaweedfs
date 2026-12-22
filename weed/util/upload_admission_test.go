package util

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUploadAdmits(t *testing.T) {
	cases := []struct {
		name                  string
		inFlight, size, limit int64
		want                  bool
	}{
		{"unlimited", 1 << 40, 1 << 30, 0, true},
		{"fits exactly", 6, 4, 10, true},
		{"would overshoot", 8, 4, 10, false},
		{"oversized alone", 0, 100, 10, true},
		{"oversized behind others", 1, 100, 10, false},
		{"zero size at limit", 10, 0, 10, true},
		{"size that would wrap the sum", 11, math.MaxInt64, 10, false},
		{"max size behind a small upload", 1, math.MaxInt64, 10, false},
		{"already over the limit", 11, 0, 10, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, UploadAdmits(c.inFlight, c.size, c.limit))
		})
	}
}

func TestCountedUploadSize(t *testing.T) {
	require.Equal(t, int64(0), CountedUploadSize(0, 8<<20))
	require.Equal(t, int64(123), CountedUploadSize(123, 8<<20))
	require.Equal(t, int64(8<<20), CountedUploadSize(-1, 8<<20))
}

func TestUploadSizeForCopies(t *testing.T) {
	const limit = 1 << 30
	cases := []struct {
		name   string
		size   int64
		copies int
		limit  int64
		want   int64
	}{
		{"one copy", 123, 1, limit, 123},
		{"no copy count", 123, 0, limit, 123},
		{"two copies", 123, 2, limit, 246},
		{"three copies", 4 << 20, 3, limit, 12 << 20},
		{"empty body", 0, 3, limit, 0},
		{"product at the limit", limit / 2, 2, limit, limit},
		{"product over the limit", 600 << 20, 2, limit, limit},
		{"size over the limit", 2 << 30, 3, limit, 2 << 30},
		{"no limit", 4 << 20, 3, 0, 4 << 20},
		{"product that would wrap", math.MaxInt64/2 + 1, 2, limit, math.MaxInt64/2 + 1},
		{"max size", math.MaxInt64, 3, limit, math.MaxInt64},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, UploadSizeForCopies(c.size, c.copies, c.limit))
		})
	}
}
