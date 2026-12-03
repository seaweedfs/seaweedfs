package layout

import (
	"context"
	"sync"
	"testing"
)

// A Reader is shared by concurrent reads (a cut's parallel uploads resolve
// chunk owners through it): concurrent first reads of a volume's id are
// safe and agree. Run under -race, an unguarded id cache fails here.
func TestReaderVolumeIDIsSafeForConcurrentReads(t *testing.T) {
	vols := map[string]Volume{}
	for _, name := range []string{"v1", "v2", "v3"} {
		vols[name] = Volume{ID: idFor(name), Name: name, Geometry: Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, Format: VolumeFormat}
	}
	fetch := func(_ context.Context, p string) ([]byte, bool, error) {
		for name, v := range vols {
			if p == "/base/"+name+"/"+VolumeName {
				b, err := v.Encode()
				return b, err == nil, err
			}
		}
		return nil, false, nil
	}
	r, err := NewReader("/base", "v1", fetch)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := 0; i < 64; i++ {
		name := []string{"v1", "v2", "v3"}[i%3]
		wg.Add(1)
		go func() {
			defer wg.Done()
			id, err := r.VolumeID(context.Background(), name)
			if err != nil {
				errs <- err
				return
			}
			if id != vols[name].ID {
				t.Errorf("volume %s: id %v, want %v", name, id, vols[name].ID)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
