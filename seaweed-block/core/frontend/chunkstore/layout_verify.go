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
	return s.listPages(ctx, p, nil)
}

// listPages is List, calling onPage (when set) after each page read: a long
// directory renews a verify pass's no-progress window page by page.
func (s *LayoutStore) listPages(ctx context.Context, p string, onPage func()) ([]string, error) {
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
		if onPage != nil {
			onPage()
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
	// Verify and the orphan tool do not read a named volume: one pointed into
	// the named namespace is refused before anything is read.
	for _, ns := range []string{layout.NamedObjectsDir, layout.NamedRecordDir} {
		if vol == ns || strings.HasPrefix(vol, ns+"/") {
			return layout.VerifyResult{}, fmt.Errorf("%w: %s", ErrNamedVolume, path.Join(base, vol))
		}
	}
	s := &LayoutStore{f: f, b: b, root: path.Join(base, vol)}
	progress := opts.Progress
	opts.List = func(ctx context.Context, p string) ([]string, error) { return s.listPages(ctx, p, progress) }
	opts.Stat = s.verifyStat
	// Keep the generation from the same lookup as the HEAD bytes walked by
	// Verify. A later lookup must confirm every observed HEAD, including live
	// dependent targets, before publishing absence/reachability findings.
	heads := map[string]layout.Head{}
	// Immutable metadata may be shared by several roots. Keep it for this
	// pass, but never retain chunk bodies or cache mutable HEAD observations.
	type metadataObject struct {
		data  []byte
		found bool
	}
	metadata := map[string]metadataObject{}
	// Verify and the orphan tool do not read an object-named volume: VOLUME
	// is read once here (the walk reuses it) and a named one is refused.
	volumePath := path.Join(s.root, layout.VolumeName)
	if data, found, err := s.Fetch(ctx, volumePath); err == nil {
		metadata[volumePath] = metadataObject{data, found}
		if v, err := layout.DecodeVolume(data); found && err == nil && v.Named() {
			return layout.VerifyResult{}, fmt.Errorf("%w: %s", ErrNamedVolume, s.root)
		}
	}
	fetch := func(ctx context.Context, p string) ([]byte, bool, error) {
		if path.Base(p) != layout.HeadName {
			parts := strings.Split(strings.TrimPrefix(p, base+"/"), "/")
			cacheable := len(parts) == 2 && parts[1] == layout.VolumeName || len(parts) == 3 && (parts[1] == layout.RootDir || parts[1] == layout.SegDir)
			if cached, ok := metadata[p]; ok && cacheable {
				return cached.data, cached.found, nil
			}
			data, found, err := s.Fetch(ctx, p)
			if cacheable && err == nil {
				metadata[p] = metadataObject{data, found}
			}
			return data, found, err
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
		if readErr == nil && progress != nil {
			progress() // each final confirmation renews the pass's window
		}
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

// verifyStat checks the filer binding and the needle's existence and size by
// HEAD. Reading and hashing the response body belongs to data depth.
func (s *LayoutStore) verifyStat(ctx context.Context, p string, expectedSize uint64) (bool, error) {
	if !path.IsAbs(p) || path.Clean(p) != p || !strings.HasPrefix(p, path.Dir(s.root)+"/") {
		return false, errors.New("chunkstore: object path outside the store base")
	}
	e, err := s.f.LookupEntry(ctx, path.Dir(p), path.Base(p))
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if e == nil || e.IsDirectory {
		return false, fmt.Errorf("%w: %s is not a file", layout.ErrCorrupt, p)
	}
	if len(e.Chunks) == 0 {
		if uint64(len(e.Content)) != expectedSize {
			return false, fmt.Errorf("%w: inline size differs from VOLUME geometry for %s", layout.ErrCorrupt, p)
		}
		if e.Attributes != nil && e.Attributes.FileSize != uint64(len(e.Content)) {
			return false, fmt.Errorf("%w: inline size mismatch for %s", layout.ErrCorrupt, p)
		}
		return true, nil
	}
	if len(e.Content) != 0 || len(e.Chunks) != 1 || e.Chunks[0] == nil || e.Chunks[0].Offset != 0 || e.Chunks[0].FileId == "" || e.Attributes == nil || e.Attributes.FileSize != e.Chunks[0].Size || e.Attributes.FileSize != expectedSize {
		return false, fmt.Errorf("%w: invalid file binding or size for %s", layout.ErrCorrupt, p)
	}
	head, ok := s.b.(BlobHeaders)
	if !ok {
		return false, errors.New("chunkstore: verify needs needle HEAD support")
	}
	size, err := head.HeadBlob(ctx, e.Chunks[0].FileId)
	if errors.Is(err, ErrBlobNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if size != expectedSize {
		return false, fmt.Errorf("%w: needle size differs from VOLUME geometry for %s", layout.ErrCorrupt, p)
	}
	return true, nil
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
