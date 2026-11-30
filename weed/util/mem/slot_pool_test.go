package mem

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestAllocateFree(t *testing.T) {
	buf := Allocate(12)
	Free(buf)
	if cap(buf) != min_size {
		t.Errorf("min size error allocated capacity=%d", cap(buf))
	}
	if len(buf) != 12 {
		t.Errorf("size error")
	}

	buf = Allocate(4883)
	Free(buf)
	if cap(buf) != 1024<<bitCount(4883) {
		t.Errorf("min size error allocated capacity=%d", cap(buf))
	}
	if len(buf) != 4883 {
		t.Errorf("size error")
	}

}

func TestAllocateFreeEdgeCases(t *testing.T) {
	assert.Equal(t, 1, bitCount(2048))
	assert.Equal(t, 2, bitCount(2049))

	buf := Allocate(2048)
	Free(buf)
	buf = Allocate(2049)
	Free(buf)
}

func TestBitCount(t *testing.T) {
	count := bitCount(12)
	if count != 0 {
		t.Errorf("bitCount error count=%d", count)
	}
	if count != bitCount(min_size) {
		t.Errorf("bitCount error count=%d", count)
	}

}

func TestAllocationSize(t *testing.T) {
	for _, size := range []int{0, 1, 1024, 1025, 4883, 2 << 20} {
		buf := Allocate(size)
		assert.Equal(t, cap(buf), AllocationSize(size))
		Free(buf)
	}
	assert.Equal(t, 257<<20, AllocationSize(257<<20))
}

func TestFreeKeepsOnlySlotSizedBuffers(t *testing.T) {
	for _, buf := range [][]byte{nil, make([]byte, 1500), make([]byte, 3000)} {
		Free(buf)
		for _, size := range []int{1, 2048, 4096} {
			got := Allocate(size)
			assert.Equal(t, AllocationSize(size), cap(got))
			Free(got)
		}
	}
}

func TestSlotPoolGetPut(t *testing.T) {
	for _, tc := range []struct{ size, wantCap int }{
		{0, 1 << 10},
		{4 << 10, 4 << 10},
		{(32 << 10) + 1, 64 << 10},
		{40 << 10, 64 << 10},
		{(1 << 20) + 1, 2 << 20},
		{3 << 20, 4 << 20},
	} {
		buf := SlotPool{}.Get(tc.size)
		if len(*buf) != tc.size || cap(*buf) != tc.wantCap {
			t.Errorf("Get(%d): len %d cap %d, want len %d cap %d", tc.size, len(*buf), cap(*buf), tc.size, tc.wantCap)
		}
		SlotPool{}.Put(buf)
	}
}
