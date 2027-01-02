package durable_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// runStorage lists the reads that reach it. A run ends before a block of alone.
type runStorage struct {
	*storage.BlockStore
	alone map[uint32]bool
	fail  error
	calls []string
}

func (s *runStorage) Read(lba uint32) ([]byte, error) {
	s.calls = append(s.calls, fmt.Sprint(lba))
	return s.BlockStore.Read(lba)
}

func (s *runStorage) ReadRun(_ context.Context, lba uint32, p []byte) (int, error) {
	if s.fail != nil {
		return 0, s.fail
	}
	if len(p)%512 != 0 {
		return 0, fmt.Errorf("a run of %d bytes, not of whole blocks", len(p))
	}
	n := 0
	for ; n < len(p)/512 && !s.alone[lba+uint32(n)]; n++ {
		block, err := s.BlockStore.Read(lba + uint32(n))
		if err != nil {
			return 0, err
		}
		copy(p[n*512:], block)
	}
	if n > 0 {
		s.calls = append(s.calls, fmt.Sprintf("%d+%d", lba, n))
	}
	return n, nil
}

func TestAReadTakesRunsOfWholeBlocks(t *testing.T) {
	image := make([]byte, 16*512)
	store := &runStorage{BlockStore: storage.NewBlockStore(16, 512)}
	for lba := uint32(0); lba < 16; lba++ {
		block := image[lba*512 : (lba+1)*512]
		for i := range block {
			block[i] = byte(int(lba)*31 + i)
		}
		if _, err := store.Write(lba, block); err != nil {
			t.Fatal(err)
		}
	}
	id := frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1}
	b := durable.NewStorageBackend(store, newStubView(healthyProj(id)), id)
	b.SetOperational(true, "test")

	for _, tc := range []struct {
		what  string
		off   int64
		n     int
		alone []uint32
		want  []string
	}{
		{"whole blocks", 2 * 512, 4 * 512, nil, []string{"2+4"}},
		{"one block", 2 * 512, 512, nil, []string{"2"}},
		{"parts of the first and the last block", 2*512 + 100, 4 * 512, nil, []string{"2", "3+3", "6"}},
		{"one whole block between two parts", 2*512 + 100, 2 * 512, nil, []string{"2", "3", "4"}},
		{"a block that has to be read alone", 2 * 512, 6 * 512, []uint32{4}, []string{"2+2", "4", "5+3"}},
		{"every other block", 0, 4 * 512, []uint32{0, 2}, []string{"0", "1+1", "2", "3"}},
	} {
		t.Run(tc.what, func(t *testing.T) {
			store.calls, store.alone = nil, map[uint32]bool{}
			for _, lba := range tc.alone {
				store.alone[lba] = true
			}
			p := make([]byte, tc.n)
			if n, err := b.Read(context.Background(), tc.off, p); err != nil || n != tc.n {
				t.Fatalf("%d bytes, %v", n, err)
			}
			if !bytes.Equal(p, image[tc.off:tc.off+int64(tc.n)]) {
				t.Error("the bytes are not those of the volume")
			}
			if !reflect.DeepEqual(store.calls, tc.want) {
				t.Errorf("reads %v, want %v", store.calls, tc.want)
			}
		})
	}

	store.fail = errors.New("bad sector")
	if n, err := b.Read(context.Background(), 0, make([]byte, 1024)); n != 0 || !errors.Is(err, store.fail) {
		t.Fatalf("%d bytes, %v", n, err)
	}
}
