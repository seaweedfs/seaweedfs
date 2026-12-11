package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type volumeListDeleteProbe struct {
	Filer
	store *LayoutStore
	fail  bool
	calls int
}

func (f *volumeListDeleteProbe) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	if path.Base(dir) == layout.ListDir {
		h, found, err := f.store.ReadHead(ctx)
		if err != nil || !found || h.State != layout.StateDeleting && h.State != layout.StateDeleted {
			return fmt.Errorf("list page removed outside delete ordering: state=%s found=%v err=%v", h.State, found, err)
		}
		if string(expected[layoutVolume]) != f.store.id.String() {
			return errors.New("list page delete omitted full volume identity")
		}
		f.calls++
		if f.fail {
			f.fail = false
			return errors.New("interrupted list page removal")
		}
	}
	return f.Filer.DeleteEntry(ctx, dir, name, expected)
}

// C7: a catalog delete must leave no list objects, including unfinished snapshot
// intent pages, and its rerun must also collect a late page in that incarnation.
func TestBCatalogVolumeDeleteRemovesIntentListPages(t *testing.T) {
	for _, interrupt := range []bool{false, true} {
		t.Run(fmt.Sprintf("interrupted=%t", interrupt), func(t *testing.T) {
			ctx := context.Background()
			c, v, s, orphans := pendingIntentCatalog(t)
			dir := path.Join(c.base, v.Dir(), layout.ListDir)
			names, err := c.listAll(ctx, dir)
			if err != nil || len(names) != 2 {
				t.Fatalf("intent fixture pages=%v err=%v", names, err)
			}
			lateRel := path.Join(layout.ListDir, names[0])
			lateRaw, found, err := s.Fetch(ctx, path.Join(s.root, lateRel))
			if err != nil || !found {
				t.Fatalf("capture late page: %v %v", found, err)
			}
			// A different full identity under the same volume name is a keeper.
			keeper := newRef(t, v.Name)
			if _, err := c.CreateVolume(ctx, keeper, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
				t.Fatal(err)
			}
			ks, err := c.Store(keeper)
			if err != nil {
				t.Fatal(err)
			}
			page := layout.ListPage{VolumeID: keeper.ID, Kind: layout.ListDrop, Producer: "keeper", Generation: 1, Pages: 1, Entries: []string{orphans[0].Path()}}
			raw, err := page.Encode()
			if err != nil {
				t.Fatal(err)
			}
			ref, err := page.Ref()
			if err != nil {
				t.Fatal(err)
			}
			keeperRel, err := ref.Path()
			if err != nil {
				t.Fatal(err)
			}
			if err := ks.Create(ctx, keeperRel, raw, "keeper"); err != nil {
				t.Fatal(err)
			}
			probe := &volumeListDeleteProbe{Filer: c.f, store: s, fail: interrupt}
			c.f = probe
			_, err = c.DeleteVolume(ctx, v, okDeleteAuthority{})
			if interrupt {
				if err == nil {
					t.Fatal("list-removal interruption was ignored")
				}
				h, _, readErr := s.ReadHead(ctx)
				if readErr != nil || h.State != layout.StateDeleting {
					t.Fatalf("failed list removal marked deleted: %s %v", h.State, readErr)
				}
				_, err = c.DeleteVolume(ctx, v, okDeleteAuthority{})
			}
			if err != nil {
				t.Fatal(err)
			}
			if probe.calls < 2 {
				t.Fatalf("no actual intent page removal: %d", probe.calls)
			}
			if names, err := c.listAll(ctx, dir); err != nil || len(names) != 0 {
				t.Fatalf("C7 objects left after delete: %v err=%v", names, err)
			}
			h, _, err := s.ReadHead(ctx)
			if err != nil || h.State != layout.StateDeleted {
				t.Fatalf("final HEAD: %s %v", h.State, err)
			}
			if err := s.Create(ctx, lateRel, lateRaw, "late-dead-holder"); err != nil {
				t.Fatal(err)
			}
			if _, err := c.DeleteVolume(ctx, v, okDeleteAuthority{}); err != nil {
				t.Fatal(err)
			}
			if names, err := c.listAll(ctx, dir); err != nil || len(names) != 0 {
				t.Fatalf("late list page escaped rerun: %v %v", names, err)
			}
			got, found, err := ks.Fetch(ctx, path.Join(ks.root, keeperRel))
			if err != nil || !found || !bytes.Equal(got, raw) {
				t.Fatalf("same-name keeper changed: found=%v err=%v", found, err)
			}
		})
	}
}
