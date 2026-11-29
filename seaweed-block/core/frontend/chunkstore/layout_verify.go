package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// verifyListPage is the page size of one directory listing.
const verifyListPage = 1000

// List returns the entry names of directory p under the store base, all
// pages, in name order. A missing directory lists as empty.
func (s *LayoutStore) List(ctx context.Context, p string) ([]string, error) {
	if !path.IsAbs(p) || path.Clean(p) != p || !strings.HasPrefix(p, path.Dir(s.root)+"/") {
		return nil, errors.New("chunkstore: list path outside the store base")
	}
	var out []string
	after := ""
	for {
		page, err := s.f.ListEntries(ctx, p, "", after, verifyListPage)
		if err != nil {
			return nil, err
		}
		for _, e := range page {
			out = append(out, e.Name)
		}
		if len(page) < verifyListPage {
			return out, nil
		}
		after = page[len(page)-1].Name
	}
}

// VerifyLayout runs layout.Verify for the canonical store directory vol under
// base (VolumeDir(name, id), not a logical volume name) through this adapter's
// Fetch and List (read-only; neither uses the volume id, which the pass
// reads from VOLUME itself). f must also serve blobs, as the SWFS client does.
func VerifyLayout(ctx context.Context, f Filer, base, vol string, opts layout.VerifyOptions) (layout.VerifyResult, error) {
	b, ok := f.(Blobs)
	if !ok {
		return layout.VerifyResult{}, errors.New("chunkstore: verify needs a filer that also serves blobs")
	}
	if !path.IsAbs(base) || path.Clean(base) != base || base == "/" {
		return layout.VerifyResult{}, errors.New("chunkstore: verify needs a clean absolute chunk base")
	}
	s := &LayoutStore{f: f, b: b, root: path.Join(base, vol)}
	opts.List = s.List
	// Keep the generation from the same lookup as the HEAD bytes walked by
	// Verify. A later lookup must confirm every observed HEAD, including live
	// dependent targets, before publishing absence/reachability findings.
	heads := map[string]layout.Head{}
	fetch := func(ctx context.Context, p string) ([]byte, bool, error) {
		if path.Base(p) != layout.HeadName {
			return s.Fetch(ctx, p)
		}
		b, head, found, err := s.verifyHead(ctx, p)
		heads[p] = head
		return b, found, err
	}
	res, err := layout.Verify(ctx, base, vol, fetch, opts)
	if err != nil {
		return res, err
	}
	why := ""
	if len(heads) == 0 {
		why = "HEAD generation unavailable"
	}
	paths := make([]string, 0, len(heads))
	for p := range heads {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		_, head, found, readErr := s.verifyHead(ctx, p)
		if heads[p].Gen == 0 || !found || readErr != nil || head.Gen == 0 || head.Gen != heads[p].Gen || head.VolumeID != heads[p].VolumeID {
			why = fmt.Sprintf("HEAD changed or generation unavailable: %s", p)
			if readErr != nil {
				why += ": " + readErr.Error()
			}
			break
		}
	}
	if why != "" {
		res.Complete = false
		if res.Incomplete == "" {
			res.Incomplete = why
		}
		res.OrphansChecked = false
		kept := res.Findings[:0]
		for _, f := range res.Findings {
			if f.Class != layout.FindMissing && f.Class != layout.FindOrphan {
				kept = append(kept, f)
			}
		}
		res.Findings = kept
	}
	return res, nil
}

// verifyHead preserves inline bytes for the kernel's malformed/identity
// diagnostics; an invalid envelope has no usable generation for confirmation.
func (s *LayoutStore) verifyHead(ctx context.Context, p string) ([]byte, layout.Head, bool, error) {
	e, err := s.f.LookupEntry(ctx, path.Dir(p), layout.HeadName)
	if errors.Is(err, ErrNotFound) {
		return nil, layout.Head{}, false, nil
	}
	if err != nil {
		return nil, layout.Head{}, false, err
	}
	id, err := layout.ParseVolumeID(string(e.Extended[layoutVolume]))
	if err != nil {
		return e.Content, layout.Head{}, true, nil
	}
	h, err := DecodeLayoutHeadEntry(e, id)
	if err != nil {
		return e.Content, layout.Head{}, true, nil
	}
	return e.Content, h, true, nil
}
