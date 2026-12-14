package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// lockDir makes dir refuse unlinks, skipping where permissions are not enforced.
func lockDir(t *testing.T, dir string) {
	t.Helper()
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(dir, 0o755) })
	probe := filepath.Join(dir, "probe")
	if f, err := os.Create(probe); err == nil {
		f.Close()
		os.Remove(probe)
		t.Skip("directory permissions are not enforced here")
	}
}

// A .dat that cannot be unlinked loads again on restart, so the delete must
// fail and leave the volume registered rather than report it gone.
func TestDeleteVolumeFailsWhenDatCannotBeRemoved(t *testing.T) {
	store := newTestStore(t, 1)
	loc := store.Locations[0]
	mountCollectionVolume(t, loc, 5, "")
	n := &needle.Needle{Id: types.Uint64ToNeedleId(1), Cookie: 7, Data: []byte("keep")}
	if _, err := store.WriteVolumeNeedle(5, n, false, false); err != nil {
		t.Fatal(err)
	}
	v, _ := loc.FindVolume(5)
	datPath := v.FileName(".dat")

	lockDir(t, loc.Directory)
	if err := store.DeleteVolume(5, false, false, false); err == nil {
		t.Fatal("delete reported success with the .dat still on disk")
	}
	if _, err := os.Stat(datPath); err != nil {
		t.Fatalf(".dat: %v", err)
	}
	if got, found := loc.FindVolume(5); !found || got != v {
		t.Fatal("failed delete unregistered the volume")
	}
	if len(store.DeletedVolumesChan) != 0 {
		t.Fatal("failed delete told the master the volume is gone")
	}
	if !v.IsReadOnly() || v.UnavailableError() == nil {
		t.Fatal("failed delete left the volume in service")
	}
	if _, err := store.WriteVolumeNeedle(5, &needle.Needle{Id: types.Uint64ToNeedleId(2), Data: []byte("x")}, false, false); err == nil {
		t.Fatal("write to a half-deleted volume succeeded")
	}
	if _, err := store.ReadVolumeNeedle(5, &needle.Needle{Id: n.Id, Cookie: n.Cookie}, nil, nil); err == nil {
		t.Fatal("read from a closed volume succeeded")
	}

	os.Chmod(loc.Directory, 0o755)
	if err := store.DeleteVolume(5, false, false, false); err != nil {
		t.Fatalf("retried delete: %v", err)
	}
	if _, found := loc.FindVolume(5); found {
		t.Fatal("retried delete left the volume registered")
	}
	for _, ext := range []string{".dat", ".idx", ".vif"} {
		if _, err := os.Stat(v.FileName(ext)); !os.IsNotExist(err) {
			t.Errorf("%s survived the retried delete: %v", ext, err)
		}
	}
	if len(store.DeletedVolumesChan) != 1 {
		t.Fatalf("retried delete sent %d deletions, want 1", len(store.DeletedVolumesChan))
	}
}

func TestDeleteCollectionKeepsAVolumeItCannotRemove(t *testing.T) {
	store := newTestStore(t, 1)
	loc := store.Locations[0]
	mountCollectionVolume(t, loc, 1, "books")

	lockDir(t, loc.Directory)
	if err := store.DeleteCollection("books"); err == nil {
		t.Fatal("collection delete reported success with a volume's files on disk")
	}
	if _, found := loc.FindVolume(1); !found {
		t.Fatal("failed collection delete unregistered the volume")
	}
	if len(store.DeletedVolumesChan) != 0 {
		t.Fatal("failed collection delete told the master the volume is gone")
	}
}

func TestDeleteCollectionGoesOnPastADiskItCannotRemove(t *testing.T) {
	store := newTestStore(t, 2)
	mountCollectionVolume(t, store.Locations[0], 1, "books")
	mountCollectionVolume(t, store.Locations[1], 2, "books")

	lockDir(t, store.Locations[0].Directory)
	if err := store.DeleteCollection("books"); err == nil {
		t.Fatal("collection delete reported success with a volume's files on disk")
	}
	if _, found := store.Locations[0].FindVolume(1); !found {
		t.Fatal("failed collection delete unregistered the volume")
	}
	if _, found := store.Locations[1].FindVolume(2); found {
		t.Fatal("a failing disk stopped the delete on the next one")
	}
	if len(store.DeletedVolumesChan) != 1 {
		t.Fatalf("collection delete sent %d deletions, want 1", len(store.DeletedVolumesChan))
	}
}
