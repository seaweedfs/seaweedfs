package storage

import (
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

type readAllRecorder struct {
	volume_server_pb.VolumeServer_ReadAllNeedlesServer
	ids []uint64
}

func (r *readAllRecorder) Send(resp *volume_server_pb.ReadAllNeedlesResponse) error {
	r.ids = append(r.ids, resp.NeedleId)
	return nil
}

// A deleted needle keeps its offset in the needle map, for readDeleted.
func TestReadAllNeedlesSkipsDeleted(t *testing.T) {
	for name, kind := range map[string]NeedleMapKind{"memory": NeedleMapInMemory, "leveldb": NeedleMapLevelDb} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			v, err := NewVolume(dir, dir, "", 1, kind, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer v.Close()
			for id := uint64(1); id <= 3; id++ {
				n := newRandomNeedle(id)
				if _, _, _, err := v.writeNeedle2(n, true, false, false); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := v.deleteNeedle2(newEmptyNeedle(2), false); err != nil {
				t.Fatal(err)
			}
			if nv, ok := v.nm.Get(types.NeedleId(2)); !ok || !nv.Size.IsDeleted() {
				t.Fatalf("deleted needle in the map: %v, found=%t", nv, ok)
			}

			stream := &readAllRecorder{}
			scanner := &VolumeFileScanner4ReadAll{Stream: stream, V: v}
			if err := ScanVolumeFileFrom(v.Version(), v.DataBackend, int64(v.SuperBlock.BlockSize()), scanner); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(stream.ids, []uint64{1, 3}) {
				t.Fatalf("streamed needles %v, want [1 3]", stream.ids)
			}
		})
	}
}
