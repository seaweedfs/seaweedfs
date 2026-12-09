package rowchannel

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// Trim deletes the batches through the sequence through and the pages that
// hold only those. The caller passes a durable committed watermark: what it
// covers is never read again.
func (in *Ingester) Trim(ctx context.Context, t Table, through uint64) error {
	state, _, err := in.Read(ctx, t)
	if err != nil {
		return err
	}
	through = min(through, state.Head.Sequence)
	pages, err := in.listPages(ctx, t)
	if err != nil {
		return err
	}
	for _, pf := range pages {
		if pf.first > through {
			continue
		}
		p, err := in.readPage(ctx, t, pf.first, pf.last)
		if err != nil {
			return err
		}
		for _, ref := range p.Refs {
			if ref.Sequence <= through {
				if err := in.deleteFile(ctx, t.batchesDir(), ref.BatchID); err != nil {
					return err
				}
			}
		}
		if pf.last <= through {
			if err := in.keepTrimmed(ctx, t, state, p); err != nil {
				return err
			}
			if err := in.deleteFile(ctx, t.pagesDir(), pageName(pf.first, pf.last)); err != nil {
				return err
			}
		}
	}
	if err := in.pruneTrimmed(ctx, t); err != nil {
		return err
	}
	for _, ref := range state.Ring {
		if ref.Sequence <= through {
			if err := in.deleteFile(ctx, t.batchesDir(), ref.BatchID); err != nil {
				return err
			}
		}
	}
	return nil
}

// Untrimmed reports whether a Trim through the sequence through has not
// finished: a page it covers wholly is left, or the batch at through is.
// Trim deletes the batch at through last and a page after its batches.
func (in *Ingester) Untrimmed(ctx context.Context, t Table, through uint64) (bool, error) {
	if through == 0 {
		return false, nil
	}
	state, _, err := in.Read(ctx, t)
	if err != nil {
		return false, err
	}
	if through > state.Head.Sequence {
		return false, nil
	}
	pages, err := in.listPages(ctx, t)
	if err != nil {
		return false, err
	}
	var batchID string
	for _, pf := range pages {
		if pf.last <= through {
			return true, nil
		}
		if pf.first <= through && batchID == "" {
			p, err := in.readPage(ctx, t, pf.first, pf.last)
			if err != nil {
				return false, err
			}
			batchID = p.Refs[through-p.First].BatchID
		}
	}
	for _, ref := range state.Ring {
		if ref.Sequence == through {
			batchID = ref.BatchID
		}
	}
	if batchID == "" {
		return false, nil
	}
	err = in.filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		_, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: t.batchesDir(), Name: batchID})
		return err
	})
	if errors.Is(err, filer_pb.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// SweepOrphans deletes the batch files no reservation, ring or page names:
// uploads whose reservation was revoked or released. The files are listed
// before the channel is read, so a file being published is still reserved
// in the state read.
func (in *Ingester) SweepOrphans(ctx context.Context, t Table) (int, error) {
	files, err := in.listFiles(ctx, t.batchesDir())
	if err != nil || len(files) == 0 {
		return 0, err
	}
	state, _, err := in.Read(ctx, t)
	if err != nil {
		return 0, err
	}
	referenced := make(map[string]bool)
	for _, r := range state.Reservations {
		referenced[r.BatchID] = true
	}
	for _, ref := range state.Ring {
		referenced[ref.BatchID] = true
	}
	pages, err := in.listPages(ctx, t)
	if err != nil {
		return 0, err
	}
	for _, pf := range pages {
		p, err := in.readPage(ctx, t, pf.first, pf.last)
		if err != nil {
			return 0, err
		}
		for _, ref := range p.Refs {
			referenced[ref.BatchID] = true
		}
	}
	swept := 0
	for _, f := range files {
		if referenced[f.Name] {
			continue
		}
		if err := in.deleteFile(ctx, t.batchesDir(), f.Name); err != nil {
			return swept, err
		}
		swept++
	}
	return swept, nil
}

// Reconcile is the periodic pass over a channel: it revokes overdue
// reservations, pages a ring above half its capacity and sweeps orphaned
// batches, so a channel recovers even while no admission succeeds.
func (in *Ingester) Reconcile(ctx context.Context, t Table) error {
	if _, err := in.RevokeExpired(ctx, t); err != nil {
		return err
	}
	if err := in.Page(ctx, t); err != nil {
		return err
	}
	_, err := in.SweepOrphans(ctx, t)
	return err
}

// keepTrimmed copies a page a trim removes into the trimmed pages.
func (in *Ingester) keepTrimmed(ctx context.Context, t Table, state *State, p *page) error {
	data, err := json.Marshal(p)
	if err != nil {
		return err
	}
	return in.writeFile(ctx, t.trimmedDir(), pageName(p.First, p.Last), state.placement(), data, nil, "application/json")
}

// pruneTrimmed deletes the trimmed pages whose every batch was admitted
// longer than revokedRetention ago: no publication of theirs reruns.
func (in *Ingester) pruneTrimmed(ctx context.Context, t Table) error {
	pages, err := in.listPagesIn(ctx, t.trimmedDir())
	if err != nil {
		return err
	}
	for _, pf := range pages {
		p, err := in.readPageIn(ctx, t, pf.dir, pf.first, pf.last)
		if err == nil {
			newest := slices.MaxFunc(p.Refs, func(a, b BatchRef) int { return cmp.Compare(a.AdmittedNs, b.AdmittedNs) })
			if in.now().UnixNano()-newest.AdmittedNs <= int64(revokedRetention) {
				continue
			}
		} else if !errors.Is(err, ErrPageMismatch) {
			return err
		}
		if err := in.deleteFile(ctx, pf.dir, pageName(pf.first, pf.last)); err != nil {
			return err
		}
	}
	return nil
}
