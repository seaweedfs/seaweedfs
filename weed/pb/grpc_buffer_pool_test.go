package pb

import (
	"strconv"
	"testing"

	"google.golang.org/grpc/mem"
)

// The proto codec takes its buffers from the process-wide default pool.
func TestGrpcBufferPoolIsTheDefault(t *testing.T) {
	if mem.DefaultBufferPool() != grpcBufferPool {
		t.Fatal("gRPC's default buffer pool is not grpcBufferPool")
	}
}

func TestGrpcBufferPoolTiers(t *testing.T) {
	for _, tc := range []struct{ size, wantCap int }{
		{4 << 10, 4 << 10},
		{(32 << 10) + 1, 64 << 10},
		{40 << 10, 64 << 10},
		{100 << 10, 128 << 10},
		{(256 << 10) + 1, 512 << 10},
		{1 << 20, 1 << 20},
	} {
		buf := grpcBufferPool.Get(tc.size)
		if len(*buf) != tc.size || cap(*buf) != tc.wantCap {
			t.Errorf("Get(%d): len %d cap %d, want len %d cap %d", tc.size, len(*buf), cap(*buf), tc.size, tc.wantCap)
		}
		grpcBufferPool.Put(buf)
	}
}

// A message between 32 KB and 1 MB takes a buffer from the pool, which zeroes
// the whole buffer before handing it out. Compares gRPC's default tiers with
// grpcBufferPool.
func BenchmarkGrpcBufferPoolGet(b *testing.B) {
	defaultTiers, err := mem.NewBinaryTieredBufferPool(8, 12, 14, 15, 20)
	if err != nil {
		b.Fatal(err)
	}
	for _, size := range []int{40 << 10, 100 << 10, 300 << 10} {
		for _, p := range []struct {
			name string
			pool mem.BufferPool
		}{{"grpc-default", defaultTiers}, {"power-of-two", grpcBufferPool}} {
			b.Run(p.name+"/"+strconv.Itoa(size>>10)+"KB", func(b *testing.B) {
				b.SetBytes(int64(size))
				for i := 0; i < b.N; i++ {
					p.pool.Put(p.pool.Get(size))
				}
			})
		}
	}
}
