package layout

import "testing"

// THE FIRST RECORD OF A VOLUME STARTED FROM A PUBLISHED IMAGE.
// One constructor builds every birth: this one names the root the start wrote
// under the new id, at the image's position, and its birth carries the
// image's id and geometry. It is Detached, idle, unclaimed, version 1, as a
// plain create's record is; it decodes as a named record; and its birth is
// not a plain create's birth.
func TestNamedBirthOfImageNamesItsRootAndItsBase(t *testing.T) {
	id, _ := NewVolumeID()
	image, _ := NewVolumeID()
	g := Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 8 * 4096}
	root := RootName{Hash: Sum([]byte("a root this start wrote")), SessionGen: 1}
	h, err := NamedBirthOfImage(id, g, image, root, 7, 123)
	if err != nil {
		t.Fatal(err)
	}
	if h.Current == nil || *h.Current != root || h.Position != 7 || h.CurrentBytes == nil || *h.CurrentBytes != 123 {
		t.Fatalf("the born record: image %v position %d size %v; want the start's root %s at position 7, size 123", h.Current, h.Position, h.CurrentBytes, root)
	}
	if base, ok := h.BirthBase(); !ok || base != image {
		t.Fatalf("the birth's base: %s (%t); want the image's id %s", base, ok, image)
	}
	if got, ok := h.Birth(); !ok || got != g {
		t.Fatalf("the birth's geometry: %+v (%t); want %+v", got, ok, g)
	}
	if h.State != StateDetached || h.Activity.Kind != ActIdle || h.Holder != "" || h.Epoch != 0 || h.Version != HeadVersion1 || h.VolumeID != id || len(h.Snapshots) != 0 {
		t.Fatalf("the born record: %+v; want Detached, idle, unclaimed, version 1, no snapshot", h)
	}
	raw, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	back, opened, err := DecodeNamedHead(raw, 1, nil)
	if err != nil || back.Current == nil || *back.Current != root || opened.ID != id || opened.Base != image || opened.Geometry != g {
		t.Fatalf("the born record does not decode as a named record with its root, id, base and geometry: %+v %v", opened, err)
	}
	// Refused: the zero base (that is a plain create), the empty root (an
	// image always names a root that is an object), a root with no generation.
	if _, err := NamedBirthOfImage(id, g, VolumeID{}, root, 7, 123); err == nil {
		t.Fatal("a birth of an image with no base was built")
	}
	if _, err := NamedBirthOfImage(id, g, image, EmptyRoot, 0, 123); err == nil {
		t.Fatal("a birth of an image on the empty root was built")
	}
	if _, err := NamedBirthOfImage(id, g, image, RootName{Hash: root.Hash}, 7, 123); err == nil {
		t.Fatal("a birth of an image on a root with no session generation was built")
	}
}
