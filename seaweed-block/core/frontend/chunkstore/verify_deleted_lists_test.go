package chunkstore

import (
	"context"
	"path"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// Old deletes left list pages behind. Only a confirmed deleted incarnation
// makes those names reportable; active/pending work is not inferred orphaned.
func TestVerifyReportsDeletedVolumeListPagesWithoutMutation(t *testing.T) {
	for _, state := range []string{layout.StateLive, layout.StateDeleting, layout.StateDeleted} {
		for _, orphans := range []bool{false, true} {
			t.Run(state+"/orphans="+map[bool]string{true: "yes", false: "no"}[orphans], func(t *testing.T) {
				fb, id := verifyFixtureVolume(t)
				dir := layout.VolumeDir("v", id)
				hp := path.Join("/blocks", dir, layout.HeadName)
				h, err := layout.DecodeHead(fb.fakeFiler.entries[hp].Content, 1, id)
				if err != nil {
					t.Fatal(err)
				}
				h.State = state
				raw, err := h.Encode()
				if err != nil {
					t.Fatal(err)
				}
				fb.fakeFiler.entries[hp].Content = raw
				hash := strings.Repeat("a", 64)
				rel := path.Join(dir, layout.ListDir, hash)
				putFile(t, fb.fakeFiler, path.Join("/blocks", rel), []byte("old list page"))
				// Another full identity under the same name is outside this pass.
				other, err := layout.NewVolumeID()
				if err != nil {
					t.Fatal(err)
				}
				putFile(t, fb.fakeFiler, path.Join("/blocks", layout.VolumeDir("v", other), layout.ListDir, hash), []byte("keeper"))
				before := snapshotStore(fb)
				r, err := VerifyLayout(context.Background(), fb, "/blocks", dir, layout.VerifyOptions{Orphans: orphans})
				if err != nil || !r.Complete {
					t.Fatalf("verify: %+v %v", r, err)
				}
				want := 0
				if state == layout.StateDeleted && orphans {
					want = 1
				}
				if len(r.Findings) != want {
					t.Fatalf("findings=%+v want %d", r.Findings, want)
				}
				if want == 1 && (r.Findings[0].Class != layout.FindOrphan || r.Findings[0].Path != rel) {
					t.Fatalf("wrong report: %+v", r.Findings)
				}
				if snapshotStore(fb) != before {
					t.Fatal("report changed filer entries or blobs")
				}
			})
		}
	}
}

func TestVerifyDeletedListPagesRequireStableHead(t *testing.T) {
	for _, mode := range []string{"stable", "advance", "absent", "error", "unknown", "initial-unknown"} {
		t.Run(mode, func(t *testing.T) {
			fb, id := verifyFixtureVolume(t)
			dir := layout.VolumeDir("v", id)
			hp := path.Join("/blocks", dir, layout.HeadName)
			h, err := layout.DecodeHead(fb.fakeFiler.entries[hp].Content, 1, id)
			if err != nil {
				t.Fatal(err)
			}
			h.State = layout.StateDeleted
			raw, err := h.Encode()
			if err != nil {
				t.Fatal(err)
			}
			fb.fakeFiler.entries[hp].Content = raw
			putFile(t, fb.fakeFiler, path.Join("/blocks", dir, layout.ListDir, strings.Repeat("a", 64)), []byte("leftover"))
			f := &verifyChangingHead{filerBlobs: fb, mode: mode}
			r, err := VerifyLayout(context.Background(), f, "/blocks", dir, layout.VerifyOptions{Orphans: true})
			if err != nil {
				t.Fatal(err)
			}
			if mode == "stable" {
				if !r.Complete || !r.OrphansChecked || len(r.Findings) != 1 || r.Findings[0].Class != layout.FindOrphan {
					t.Fatalf("stable report: %+v", r)
				}
			} else if r.Complete || r.OrphansChecked || len(r.Findings) != 0 {
				t.Fatalf("unstable report: %+v", r)
			}
		})
	}
}

// Recreate the actual v1.1 residue: valid intent pages left in a directory
// whose volume-delete has finished, including the now-absent root objects.
func TestVerifyReportsListResidueAfterCatalogDelete(t *testing.T) {
	ctx := context.Background()
	c, v, st, _ := pendingIntentCatalog(t)
	names, err := c.listAll(ctx, path.Join(st.root, layout.ListDir))
	if err != nil || len(names) != 2 {
		t.Fatalf("pages=%v err=%v", names, err)
	}
	pages := map[string][]byte{}
	for _, n := range names {
		raw, found, err := st.Fetch(ctx, path.Join(st.root, layout.ListDir, n))
		if err != nil || !found {
			t.Fatalf("capture page: %v %v", found, err)
		}
		pages[n] = raw
	}
	if _, err := c.DeleteVolume(ctx, v, okDeleteAuthority{}); err != nil {
		t.Fatal(err)
	}
	for n, raw := range pages {
		if err := st.Create(ctx, path.Join(layout.ListDir, n), raw, "legacy-leftover"); err != nil {
			t.Fatal(err)
		}
	}
	backend := struct {
		Filer
		Blobs
	}{c.f, c.b}
	r, err := VerifyLayout(ctx, backend, c.base, v.Dir(), layout.VerifyOptions{Orphans: true, ExpectedID: v.ID})
	if err != nil || !r.Complete || !r.OrphansChecked || !r.MasterIdentityChecked {
		t.Fatalf("verify deleted: %+v %v", r, err)
	}
	reported := map[string]bool{}
	for _, f := range r.Findings {
		if f.Class == layout.FindOrphan && strings.HasPrefix(f.Path, path.Join(v.Dir(), layout.ListDir)+"/") {
			reported[path.Base(f.Path)] = true
		}
	}
	if len(reported) != len(pages) {
		t.Fatalf("pages not reported: %+v", r)
	}
	for n, raw := range pages {
		got, found, err := st.Fetch(ctx, path.Join(st.root, layout.ListDir, n))
		if err != nil || !found || string(got) != string(raw) {
			t.Fatalf("report changed page %s: %v %v", n, found, err)
		}
	}
}
