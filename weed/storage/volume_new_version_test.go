package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

func TestNewVolumeRunsAsItsSuperBlockVersion(t *testing.T) {
	for _, version := range []needle.Version{needle.Version1, needle.Version2, needle.Version3} {
		for _, leftoverVif := range []bool{false, true} {
			dir := t.TempDir()
			if leftoverVif {
				if err := os.WriteFile(filepath.Join(dir, "1.vif"), []byte("{}"), 0644); err != nil {
					t.Fatal(err)
				}
			}
			open := func() *Volume {
				v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, version, 0, 0)
				if err != nil {
					t.Fatalf("version %d: %v", version, err)
				}
				if v.Version() != version {
					t.Errorf("version %d, leftover .vif %v: the volume runs as version %d", version, leftoverVif, v.Version())
				}
				return v
			}

			v := open()
			want := newRandomNeedle(1)
			_, _, _, err := v.writeNeedle2(want, true, false, false)
			v.Close()
			if err != nil {
				t.Fatalf("version %d: write: %v", version, err)
			}

			v = open()
			got := &needle.Needle{Id: 1}
			_, err = v.readNeedle(got, nil, nil)
			v.Close()
			if err != nil || !bytes.Equal(got.Data, want.Data) {
				t.Errorf("version %d, leftover .vif %v: read after a reload: %d bytes, err %v", version, leftoverVif, len(got.Data), err)
			}
		}
	}
}
